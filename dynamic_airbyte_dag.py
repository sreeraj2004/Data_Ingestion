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
from airbyte_client import AirbyteClient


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
    client = AirbyteClient()
    
    try:
        # Create destination (idempotent)
        dest_config = {
            "s3_endpoint": config['destinations'][0]['config']['s3_endpoint'],
            "s3_bucket_name": config['destinations'][0]['config']['s3_bucket_name'],
            "s3_bucket_path": "data",  # Required field
            "s3_bucket_region": config['destinations'][0]['config'].get('s3_bucket_region', 'us-east-1'),
            "access_key_id": config['destinations'][0]['config']['access_key_id'],
            "secret_access_key": config['destinations'][0]['config']['secret_access_key'],
            "format": {
                "format_type": "Parquet"
            }
        }
        destination_id = client.create_destination("minio_bronze", dest_config)
        print(f"Destination created/found: {destination_id}")
        
        # Process each enabled source
        created_sources = []
        
        for source in config['sources']:
            if not source['enabled']:
                continue
                
            source_name = source['name']
            print(f"Processing source: {source_name}")
            
            # Only process supported source types
            if source['type'] not in ['mysql', 'postgresql']:
                print(f"Skipping unsupported source type: {source['type']}")
                continue
            
            # Create source (idempotent)
            source_config = prepare_source_config(source)
            source_id = client.create_source(source_name, source['type'], source_config)
            created_sources.append(source_name)
            
            # Create connection (idempotent)
            connection_name = f"{source_name}_to_bronze"
            connection_id = client.create_connection(source_id, destination_id, connection_name)
            print(f"Connection created/found: {connection_name}")
        
        # Store results in XCom
        context['task_instance'].xcom_push(key='created_sources', value=created_sources)
        context['task_instance'].xcom_push(key='destination_id', value=destination_id)
        
        print(f"✅ Successfully processed {len(created_sources)} sources")
        
    except Exception as e:
        error_msg = f"Failed to setup Airbyte resources: {str(e)}"
        print(f"❌ {error_msg}")
        raise Exception(error_msg)


def prepare_source_config(source):
    """Prepare source configuration for Airbyte API"""
    config = source['config'].copy()
    
    if source['type'] == 'mysql':
        return {
            "host": config['host'],
            "port": config['port'],
            "database": config['database'],
            "username": config['username'],
            "password": config['password'],
            "replication_method": {
                "method": "STANDARD"
            }
        }
    
    elif source['type'] == 'postgresql':
        return {
            "host": config['host'],
            "port": config['port'],
            "database": config['database'],
            "username": config['username'],
            "password": config['password'],
            "replication_method": {
                "method": "Standard"
            }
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