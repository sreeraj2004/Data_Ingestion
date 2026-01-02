"""
Dynamic Airbyte Pipeline DAG
Reads pipeline_config.yaml and creates/manages Airbyte sources and connections
"""
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
import yaml
import os
import re
import json
import logging
from pathlib import Path
from airbyte_client import AirbyteClient


def setup_custom_logging(config):
    """Setup custom logging based on pipeline configuration"""
    log_config = config['logging']
    
    # Create custom logger
    logger = logging.getLogger('pipeline')
    logger.setLevel(getattr(logging, log_config['level']))
    
    # Create log directory if needed
    if log_config['log_to_file']:
        log_dir = Path(log_config['log_dir'])
        log_dir.mkdir(parents=True, exist_ok=True)
        
        # File handler with structured logging
        log_file = log_dir / f"pipeline_{datetime.now().strftime('%Y%m%d')}.log"
        file_handler = logging.FileHandler(log_file)
        
        if log_config['structured_logging']:
            formatter = logging.Formatter(
                '%(asctime)s - %(name)s - %(levelname)s - %(message)s - '
                f"trace_id:{datetime.now().strftime('%Y%m%d_%H%M%S')}"
            )
        else:
            formatter = logging.Formatter('%(asctime)s - %(levelname)s - %(message)s')
        
        file_handler.setFormatter(formatter)
        logger.addHandler(file_handler)
    
    return logger


def track_schema_changes(source_name, old_schema, new_schema, config):
    """Track and log schema changes"""
    schema_config = config['schema_evolution']
    
    if not schema_config['enabled']:
        return
    
    changes = []
    
    # Compare schemas
    old_fields = {field['name']: field for field in old_schema.get('streams', [{}])[0].get('json_schema', {}).get('properties', {}).items()} if old_schema else {}
    new_fields = {field['name']: field for field in new_schema.get('streams', [{}])[0].get('json_schema', {}).get('properties', {}).items()} if new_schema else {}
    
    # Detect new columns
    for field_name in new_fields:
        if field_name not in old_fields:
            changes.append({
                'type': 'column_added',
                'field': field_name,
                'action': schema_config['on_new_column'],
                'timestamp': datetime.now().isoformat()
            })
    
    # Detect removed columns
    for field_name in old_fields:
        if field_name not in new_fields:
            changes.append({
                'type': 'column_removed',
                'field': field_name,
                'action': schema_config['on_removed_column'],
                'timestamp': datetime.now().isoformat()
            })
    
    # Save schema diff if changes detected
    if changes and schema_config['track_history']:
        diff_dir = Path(schema_config['schema_diff_output'])
        diff_dir.mkdir(parents=True, exist_ok=True)
        
        diff_file = diff_dir / f"{source_name}_schema_diff_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"
        with open(diff_file, 'w') as f:
            json.dump({
                'source': source_name,
                'changes': changes,
                'old_schema': old_schema,
                'new_schema': new_schema
            }, f, indent=2)
        
        print(f"📊 Schema changes detected for {source_name}: {len(changes)} changes logged")
    
    return changes


def send_alerts(message, config, alert_type='info'):
    """Send alerts based on monitoring configuration"""
    monitoring = config['monitoring']
    
    if not monitoring['enabled']:
        return
    
    # Log the alert
    print(f"🚨 ALERT [{alert_type.upper()}]: {message}")
    
    # In a real implementation, you would send to Slack, email, etc.
    # For now, just log the alert details
    if monitoring['slack_webhook'] and alert_type in ['failure', 'schema_change']:
        print(f"📱 Would send to Slack: {message}")
    
    if monitoring['email_alerts'] and alert_type == 'failure':
        print(f"📧 Would send email alert: {message}")


def substitute_env_vars(text):
    """Replace ${VAR} and ${VAR:default} with environment variables"""
    def replacer(match):
        var_expr = match.group(1)
        if ':' in var_expr:
            var_name, default = var_expr.split(':', 1)
            return os.getenv(var_name, default)
        return os.getenv(var_expr, '')
    
    return re.sub(r'\$\{([^}]+)\}', replacer, str(text))


def load_config():
    """Load and parse pipeline configuration"""
    config_path = "/opt/airflow/dags/pipeline-config.yaml"
    
    with open(config_path, 'r') as f:
        config_text = f.read()
    
    # Substitute environment variables
    config_text = substitute_env_vars(config_text)
    
    return yaml.safe_load(config_text)


def setup_airbyte_resources(**context):
    """Main task to setup Airbyte sources, destination, and connections"""
    config = load_config()
    logger = setup_custom_logging(config)
    client = AirbyteClient()
    
    try:
        logger.info("Starting Airbyte resource setup")
        
        # Create destination (idempotent)
        bronze_config = config['bronze_layer']
        from datetime import datetime
        current_date = datetime.now().strftime(bronze_config['date_format'])
        
        dest_config = {
            "s3_endpoint": "http://host.docker.internal:9000",  # Fixed endpoint for host access
            "s3_bucket_name": config['destinations'][0]['config']['s3_bucket_name'],
            "s3_bucket_path": "bronze",  # Base path from template
            "s3_bucket_region": config['destinations'][0]['config'].get('s3_bucket_region', 'us-east-1'),
            "access_key_id": config['destinations'][0]['config']['access_key_id'],
            "secret_access_key": config['destinations'][0]['config']['secret_access_key'],
            "file_name_pattern": f"{{source_type}}/{current_date}/{{table}}.{bronze_config['format']}",  # Use bronze_layer template
            "format": {
                "format_type": bronze_config['format'].title(),
                "compression": bronze_config['compression'].upper()
            }
        }
        destination_id = client.create_destination("minio_bronze", dest_config)
        logger.info(f"Destination created/found: {destination_id}")
        
        # Process each enabled source
        created_sources = []
        
        for source in config['sources']:
            if not source['enabled']:
                continue
                
            source_name = source['name']
            logger.info(f"Processing source: {source_name}")
            
            # Only process supported source types
            if source['type'] not in ['mysql', 'postgresql', 'csv']:
                logger.warning(f"Skipping unsupported source type: {source['type']}")
                continue
            
            # Schema evolution tracking
            old_schema = None  # In real implementation, load from metadata store
            
            # Create source (idempotent)
            source_config = prepare_source_config(source)
            source_id = client.create_source(source_name, source['type'], source_config)
            created_sources.append(source_name)
            
            # Get new schema and track changes
            try:
                schema_response = client.discover_schema(source_id)
                new_schema = schema_response.get('catalog') if schema_response else None
                
                if config['schema_evolution']['enabled'] and old_schema:
                    changes = track_schema_changes(source_name, old_schema, new_schema, config)
                    if changes:
                        send_alerts(f"Schema changes detected in {source_name}: {len(changes)} changes", config, 'schema_change')
            except Exception as e:
                logger.warning(f"Could not track schema changes for {source_name}: {e}")
            
            # Create connection (idempotent)
            connection_name = f"{source_name}_to_bronze"
            connection_id = client.create_connection(source_id, destination_id, connection_name)
            logger.info(f"Connection created/found: {connection_name}")
        
        # Store results in XCom
        context['task_instance'].xcom_push(key='created_sources', value=created_sources)
        context['task_instance'].xcom_push(key='destination_id', value=destination_id)
        
        logger.info(f"✅ Successfully processed {len(created_sources)} sources")
        
    except Exception as e:
        error_msg = f"Failed to setup Airbyte resources: {str(e)}"
        logger.error(error_msg)
        send_alerts(error_msg, config, 'failure')
        raise Exception(error_msg)


def prepare_source_config(source):
    """Prepare source configuration for Airbyte API"""
    config = source['config'].copy()
    
    if source['type'] == 'mysql':
        return {
            "host": "host.docker.internal",  # Hardcoded for Airbyte host access
            "port": config['port'],
            "database": config['database'],
            "username": config['username'],
            "password": config['password'],
            "ssl_mode": {"mode": "preferred"},
            "replication_method": {
                "method": "STANDARD"
            }
        }
    
    elif source['type'] == 'postgresql':
        return {
            "host": "host.docker.internal",  # Hardcoded for Airbyte host access
            "port": config['port'],
            "database": config['database'],
            "username": config['username'],
            "password": config['password'],
            "ssl_mode": {"mode": "prefer"},
            "replication_method": {
                "method": "Standard"
            }
        }
    
    elif source['type'] == 'csv':
        return {
            "url": config['url'],
            "format": config['format'],
            "dataset_name": config['dataset_name'],
            "provider": config['provider']
        }
    
    elif source['type'] == 'mongodb':
        return {
            "host": "host.docker.internal",
            "port": config['port'],
            "database": config['database'],
            "username": config['username'],
            "password": config['password'],
            "auth_source": config.get('auth_source', 'admin')
        }
    
    elif source['type'] == 'kafka':
        return {
            "bootstrap_servers": config['bootstrap_servers'],
            "security_protocol": config.get('security_protocol', 'PLAINTEXT'),
            "group_id": "airbyte-group",
            "auto_offset_reset": "latest"
        }
    
    elif source['type'] == 'json':
        return {
            "url": config['url'],
            "format": config['format'],
            "dataset_name": config['dataset_name'],
            "provider": config['provider']
        }
    
    elif source['type'] == 'rest_api':
        return {
            "name": config['name'],
            "base_url": config['base_url'],
            "path": config['path']
        }
    
    return config


# DAG Definition
default_args = {
    'owner': 'data-team',
    'depends_on_past': False,
    'start_date': datetime(2025, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5)
}

dag = DAG(
    'dynamic_airbyte_pipeline',
    default_args=default_args,
    description='Dynamic Airbyte source and connection management',
    schedule_interval=None,  # Manual trigger
    catchup=False,
    tags=['airbyte', 'ingestion', 'dynamic']
)

def trigger_syncs(**context):
    """Trigger syncs for all connections after setup"""
    client = AirbyteClient()
    
    # Get all connections
    connections_response = client.list_connections()
    connections = connections_response if isinstance(connections_response, list) else connections_response.get('data', [])
    
    if not connections:
        print("⚠️ No connections found to sync")
        return []
    
    sync_results = []
    failed_syncs = []
    
    for connection in connections:
        connection_id = connection['connectionId']
        name = connection['name']
        
        print(f"Triggering sync for connection: {name} ({connection_id})")
        
        try:
            job = client.trigger_sync(connection_id)
            if job and job.get('status') != 'already_running':
                sync_results.append({
                    'connection_id': connection_id,
                    'connection_name': name,
                    'job_id': job.get('jobId'),
                    'status': 'triggered'
                })
                print(f"✅ Sync triggered for {name}")
            elif job and job.get('status') == 'already_running':
                sync_results.append({
                    'connection_id': connection_id,
                    'connection_name': name,
                    'status': 'already_running'
                })
                print(f"✅ Sync already running for {name}")
            
        except Exception as e:
            print(f"❌ Failed to trigger sync for {name}: {str(e)}")
            failed_syncs.append({
                'connection_id': connection_id,
                'connection_name': name,
                'error': str(e)
            })
    
    # Fail the task if any critical syncs failed
    if failed_syncs:
        error_msg = f"Failed to trigger {len(failed_syncs)} syncs: {[f['connection_name'] for f in failed_syncs]}"
        print(f"❌ {error_msg}")
        raise Exception(error_msg)
    
    print(f"✅ Successfully processed {len(sync_results)} connections")
    return sync_results

# Tasks
setup_task = PythonOperator(
    task_id='setup_airbyte_resources',
    python_callable=setup_airbyte_resources,
    dag=dag
)

trigger_syncs_task = PythonOperator(
    task_id='trigger_syncs',
    python_callable=trigger_syncs,
    dag=dag
)

# Task dependencies
setup_task >> trigger_syncs_task