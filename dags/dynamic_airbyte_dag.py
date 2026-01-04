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
    # Try updated config first, fallback to original
    config_paths = [
        "/opt/airflow/dags/pipeline-config-updated.yaml",
        "/opt/airflow/dags/pipeline-config.yaml"
    ]
    
    for config_path in config_paths:
        try:
            with open(config_path, 'r') as f:
                config_text = f.read()
            
            # Substitute environment variables
            config_text = substitute_env_vars(config_text)
            
            print(f"✅ Loaded config from: {config_path}")
            return yaml.safe_load(config_text)
        except FileNotFoundError:
            continue
    
    raise FileNotFoundError("No configuration file found")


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
            "s3_endpoint": "http://host.docker.internal:9000",
            "s3_bucket_name": config['destinations'][0]['config']['s3_bucket_name'],
            "s3_bucket_path": "bronze",
            "s3_bucket_region": config['destinations'][0]['config'].get('s3_bucket_region', 'us-east-1'),
            "access_key_id": config['destinations'][0]['config']['access_key_id'],
            "secret_access_key": config['destinations'][0]['config']['secret_access_key'],
            "file_name_pattern": "{stream_name}.parquet",
            "format": {
                "format_type": bronze_config['format'].title(),
                "compression": bronze_config['compression'].upper()
            }
        }
        # Create single destination with dynamic path format
        destination_id = client.create_destination("minio_bronze", dest_config, "bronze")
        logger.info(f"Destination created/found: {destination_id}")
        
        # Process each enabled source
        created_sources = []
        
        for source in config['sources']:
            if not source['enabled']:
                continue
                
            source_name = source['name']
            source_type = source['type']
            logger.info(f"Processing source: {source_name} (type: {source_type})")
            
            # Process all source types dynamically - no hardcoding
            try:
                source_config = prepare_source_config(source)
                source_id = client.create_source(source_name, source['type'], source_config)
                created_sources.append(source_name)
                
                # Get new schema and track changes
                try:
                    schema_response = client.discover_schema(source_id)
                    new_schema = schema_response.get('catalog') if schema_response else None
                    
                    old_schema = None  # In real implementation, load from metadata store
                    if config['schema_evolution']['enabled'] and old_schema:
                        changes = track_schema_changes(source_name, old_schema, new_schema, config)
                        if changes:
                            send_alerts(f"Schema changes detected in {source_name}: {len(changes)} changes", config, 'schema_change')
                except Exception as e:
                    logger.warning(f"Could not track schema changes for {source_name}: {e}")
                
                # Create connection (idempotent) with retry logic
                connection_name = f"{source_name}_to_bronze"
                max_retries = 3
                for attempt in range(max_retries):
                    try:
                        connection_id = client.create_connection(source_id, destination_id, connection_name, source['config'], source_type)
                        logger.info(f"Connection created/found: {connection_name}")
                        break
                    except Exception as conn_error:
                        if attempt < max_retries - 1:
                            logger.warning(f"Connection attempt {attempt + 1} failed for {source_name}, retrying...")
                            import time
                            time.sleep(5)  # Wait 5 seconds before retry
                        else:
                            logger.warning(f"Failed to create connection for {source_name} after {max_retries} attempts: {str(conn_error)[:200]}...")
                            print(f"❌ Connection error for {source_name}: {str(conn_error)}")
                            # Continue processing other sources even if connection fails
                
            except Exception as e:
                logger.warning(f"Skipping source {source_name}: {str(e)[:200]}...")  # Truncate long errors
                print(f"❌ Full error for {source_name}: {str(e)}")  # Full error in logs
                continue
        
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
    """Prepare source configuration for Airbyte API - completely dynamic"""
    config = source['config'].copy()
    source_type = source['type']
    
    # Apply universal transformations for containerized environments
    if 'host' in config and config['host'] not in ['host.docker.internal', 'localhost']:
        # Replace any host with docker internal for Airbyte container access
        config['host'] = "host.docker.internal"
    
    # MongoDB specific configuration - ensure database_config is properly structured
    if source_type == 'mongodb':
        # MongoDB config is already properly structured in YAML
        # Just ensure connection string uses docker internal host
        if 'database_config' in config:
            db_config = config['database_config']
            if 'connection_string' in db_config:
                # Replace localhost with docker internal host
                conn_str = db_config['connection_string']
                if 'localhost' in conn_str:
                    db_config['connection_string'] = conn_str.replace('localhost', 'host.docker.internal')
    
    # Return the prepared config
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
    schedule=None,  # Manual trigger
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


def fix_sync_modes(**context):
    """Fix sync mode display issues by recreating connections"""
    config = load_config()
    client = AirbyteClient()
    
    print("🔧 Fixing sync mode display issues...")
    
    # Get connections that need fixing
    connections = client.list_connections()
    if isinstance(connections, dict):
        connections = connections.get('data', [])
    
    fixed_connections = []
    
    for connection in connections:
        connection_id = connection['connectionId']
        connection_name = connection['name']
        
        # Find matching source config
        source_config = None
        for source in config['sources']:
            if source['enabled'] and f"{source['name']}_to_bronze" == connection_name:
                source_config = source
                break
        
        if not source_config:
            continue
            
        print(f"🔄 Recreating connection: {connection_name}")
        
        try:
            # Delete existing connection
            client.delete_connection(connection_id)
            print(f"  ✅ Deleted old connection")
            
            # Get source and destination IDs
            source_id = connection['sourceId']
            destination_id = connection['destinationId']
            
            # Recreate with proper sync modes
            new_connection_id = client.create_connection(
                source_id, destination_id, connection_name, 
                source_config['config'], source_config['type']
            )
            
            fixed_connections.append({
                'name': connection_name,
                'old_id': connection_id,
                'new_id': new_connection_id
            })
            
            print(f"  ✅ Recreated with ID: {new_connection_id}")
            
        except Exception as e:
            print(f"  ❌ Failed to recreate {connection_name}: {e}")
    
    print(f"\n✅ Fixed {len(fixed_connections)} connections")
    return fixed_connections


def monitor_syncs_realtime(**context):
    """Real-time monitoring of sync jobs with live updates"""
    config = load_config()
    monitoring_config = config['monitoring']['realtime_monitoring']
    
    if not monitoring_config['enabled']:
        print("⚠️ Real-time monitoring is disabled")
        return
    
    client = AirbyteClient()
    
    # Get all active connections
    connections = client.list_connections()
    if isinstance(connections, dict):
        connections = connections.get('data', [])
    
    if not connections:
        print("⚠️ No connections found to monitor")
        return
    
    print(f"🔄 Starting real-time monitoring for {len(connections)} connections")
    
    # Monitor each connection
    results = []
    for connection in connections:
        connection_id = connection['connectionId']
        connection_name = connection['name']
        
        print(f"\n🔹 Monitoring: {connection_name}")
        print("=" * 60)
        
        try:
            result = client.monitor_sync_realtime(
                connection_id=connection_id,
                connection_name=connection_name,
                poll_interval=monitoring_config['poll_interval_seconds'],
                max_duration=monitoring_config['max_monitoring_duration_minutes'] * 60
            )
            
            result['connection_name'] = connection_name
            results.append(result)
            
        except Exception as e:
            print(f"❌ Error monitoring {connection_name}: {e}")
            results.append({
                'connection_name': connection_name,
                'status': 'error',
                'error': str(e)
            })
    
    # Summary
    print("\n" + "=" * 60)
    print("📊 MONITORING SUMMARY")
    print("=" * 60)
    
    for result in results:
        name = result['connection_name']
        status = result['status']
        records = result.get('records_synced', 0)
        duration = result.get('duration', 'N/A')
        
        status_emoji = {
            'succeeded': '✅',
            'failed': '❌',
            'timeout': '⏰',
            'error': '🚫'
        }.get(status, '🔹')
        
        print(f"{status_emoji} {name}: {status.upper()} | {records:,} records | {duration}")
    
    return results

# Tasks
setup_task = PythonOperator(
    task_id='setup_airbyte_resources',
    python_callable=setup_airbyte_resources,
    dag=dag
)

fix_sync_modes_task = PythonOperator(
    task_id='fix_sync_modes',
    python_callable=fix_sync_modes,
    dag=dag
)

trigger_syncs_task = PythonOperator(
    task_id='trigger_syncs',
    python_callable=trigger_syncs,
    dag=dag
)

monitor_realtime_task = PythonOperator(
    task_id='monitor_syncs_realtime',
    python_callable=monitor_syncs_realtime,
    dag=dag
)

# Task dependencies
setup_task >> fix_sync_modes_task >> trigger_syncs_task >> monitor_realtime_task