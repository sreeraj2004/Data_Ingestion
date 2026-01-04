"""
Complete Self-Contained Dynamic Airbyte Pipeline DAG
Includes all prerequisites: connection recreation, sync mode fixing, and monitoring
"""
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
import yaml
import os
import re
import json
import logging
import requests
import time
from pathlib import Path
from typing import Dict, Any, Optional


class AirbyteClient:
    """Embedded Airbyte client with connection recreation capabilities"""
    
    def __init__(self):
        self.public_base_url = "http://host.docker.internal:8000/api/public/v1"
        self.internal_base_url = "http://host.docker.internal:8000/api/v1"
        self.workspace_id = "9d8c6b20-215f-4c7e-a0fd-b82955e621f4"
        self.headers = {"Content-Type": "application/json"}
        print("✅ Airbyte client initialized")
    
    def recreate_connection_with_sync_modes(self, source_id: str, dest_id: str, name: str, source_config: dict = None):
        """Recreate connection with proper sync modes - fully automated"""
        print(f"🔄 Recreating connection {name} with correct sync modes...")
        
        # Get fresh schema
        schema_response = requests.post(
            f"{self.internal_base_url}/sources/discover_schema",
            json={"sourceId": source_id},
            headers=self.headers
        )
        
        if schema_response.status_code != 200:
            print(f"❌ Schema discovery failed: {schema_response.text}")
            return None
        
        catalog = schema_response.json()["catalog"]
        print("✅ Schema discovered")
        
        # Build correct sync catalog from YAML config
        streams = []
        for stream in catalog["streams"]:
            stream_name = stream["stream"]["name"]
            
            # Find table config in source_config
            table_config = None
            if source_config and "tables" in source_config:
                for table in source_config["tables"]:
                    if table["name"] == stream_name:
                        table_config = table
                        break
            
            if table_config:
                sync_mode = table_config.get("sync_mode", "full_refresh")
                if sync_mode == "incremental":
                    config = {
                        "syncMode": "incremental",
                        "destinationSyncMode": "append_dedup",
                        "cursorField": [table_config.get("cursor_field")],
                        "primaryKey": [[pk] for pk in table_config.get("primary_key", [])],
                        "selected": True
                    }
                else:
                    config = {
                        "syncMode": "full_refresh",
                        "destinationSyncMode": "overwrite",
                        "selected": True
                    }
            else:
                config = {
                    "syncMode": "full_refresh",
                    "destinationSyncMode": "overwrite",
                    "selected": True
                }
            
            streams.append({
                "stream": stream["stream"],
                "config": config
            })
            print(f"  ✅ {stream_name}: {config['syncMode']}")
        
        # Create new connection
        create_payload = {
            "sourceId": source_id,
            "destinationId": dest_id,
            "name": name,
            "namespaceDefinition": "source",
            "status": "active",
            "syncCatalog": {"streams": streams}
        }
        
        create_response = requests.post(
            f"{self.internal_base_url}/connections/create",
            json=create_payload,
            headers=self.headers
        )
        
        if create_response.status_code == 200:
            new_conn_id = create_response.json()["connectionId"]
            print(f"🎯 SUCCESS! Connection recreated: {new_conn_id}")
            return new_conn_id
        else:
            print(f"❌ Connection creation failed: {create_response.text}")
            return None
    
    def list_sources(self) -> list:
        try:
            response = requests.get(f"{self.public_base_url}/sources?workspaceId={self.workspace_id}", headers=self.headers)
            if response.status_code == 200:
                return response.json().get("data", [])
        except Exception as e:
            print(f"Error listing sources: {e}")
        return []
    
    def list_destinations(self) -> list:
        try:
            response = requests.get(f"{self.public_base_url}/destinations?workspaceId={self.workspace_id}", headers=self.headers)
            if response.status_code == 200:
                return response.json().get("data", [])
        except Exception as e:
            print(f"Error listing destinations: {e}")
        return []
    
    def list_connections(self) -> list:
        try:
            response = requests.get(f"{self.public_base_url}/connections?workspaceId={self.workspace_id}", headers=self.headers)
            if response.status_code == 200:
                return response.json().get("data", [])
        except Exception as e:
            print(f"Error listing connections: {e}")
        return []
    
    def create_source(self, name: str, source_type: str, config: Dict[str, Any]) -> Optional[str]:
        # Check if source exists
        existing_sources = self.list_sources()
        for source in existing_sources:
            if source.get("name") == name:
                return source["sourceId"]
        
        # Create new source
        source_definitions = {
            "mysql": "435bb9a5-7887-4809-aa58-28c27df0d7ad",
            "postgresql": "decd338e-5647-4c0b-adf4-da0e75f5a750",
            "csv": "778daa7c-feaf-4db6-96f3-70fd645acc77",
            "json": "778daa7c-feaf-4db6-96f3-70fd645acc77"
        }
        
        payload = {
            "workspaceId": self.workspace_id,
            "name": name,
            "sourceDefinitionId": source_definitions.get(source_type),
            "connectionConfiguration": config
        }
        
        response = requests.post(f"{self.internal_base_url}/sources/create", json=payload, headers=self.headers)
        if response.status_code == 200:
            return response.json()["sourceId"]
        return None
    
    def create_destination(self, name: str, config: Dict[str, Any]) -> Optional[str]:
        # Check if destination exists
        existing_destinations = self.list_destinations()
        for dest in existing_destinations:
            if dest.get("name") == name:
                return dest["destinationId"]
        
        # Create new destination
        s3_definition_id = "4816b78f-1489-44c1-9060-4b19d5fa9362"
        
        payload = {
            "workspaceId": self.workspace_id,
            "name": name,
            "destinationDefinitionId": s3_definition_id,
            "connectionConfiguration": config
        }
        
        response = requests.post(f"{self.internal_base_url}/destinations/create", json=payload, headers=self.headers)
        if response.status_code == 200:
            return response.json()["destinationId"]
        return None
    
    def trigger_sync(self, connection_id: str) -> Optional[Dict[str, Any]]:
        payload = {"connectionId": connection_id, "jobType": "sync"}
        response = requests.post(f"{self.public_base_url}/jobs", json=payload, headers=self.headers)
        if response.status_code == 200:
            return response.json()
        elif response.status_code == 409:
            return {"status": "already_running"}
        return None
    
    def get_job_status(self, job_id: str) -> Optional[Dict[str, Any]]:
        response = requests.get(f"{self.public_base_url}/jobs/{job_id}", headers=self.headers)
        if response.status_code == 200:
            return response.json()
        return None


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
    config_paths = [
        "/opt/airflow/dags/pipeline-config.yaml",
        "/opt/airflow/dags/pipeline-config-new.yaml"
    ]
    
    for config_path in config_paths:
        try:
            with open(config_path, 'r') as f:
                config_text = f.read()
            config_text = substitute_env_vars(config_text)
            print(f"✅ Loaded config from: {config_path}")
            return yaml.safe_load(config_text)
        except FileNotFoundError:
            continue
    
    raise FileNotFoundError("No configuration file found")


def prepare_source_config(source):
    """Prepare source configuration for Airbyte API"""
    config = source['config'].copy()
    
    # Replace localhost with docker internal host
    if 'host' in config:
        config['host'] = "host.docker.internal"
    
    return config


def setup_prerequisites(**context):
    """Setup all prerequisites including connection recreation"""
    print("🔧 Setting up prerequisites...")
    
    config = load_config()
    client = AirbyteClient()
    
    # Create destination
    dest_config = {
        "s3_endpoint": "http://host.docker.internal:9000",
        "s3_bucket_name": "bronze",
        "s3_bucket_path": "",
        "s3_bucket_region": "us-east-1",
        "access_key_id": os.getenv("MINIO_ACCESS_KEY", "minioadmin"),
        "secret_access_key": os.getenv("MINIO_SECRET_KEY", "minioadmin"),
        "format_type": "parquet",
        "compression": "SNAPPY"
    }
    
    destination_id = client.create_destination("minio_bronze", dest_config)
    print(f"✅ Destination ready: {destination_id}")
    
    # Process MySQL source with connection recreation
    mysql_source = None
    for source in config['sources']:
        if source['name'] == 'mysql_sales' and source['enabled']:
            mysql_source = source
            break
    
    if mysql_source:
        print("🔄 Processing MySQL source with sync mode fix...")
        
        source_config = prepare_source_config(mysql_source)
        source_id = client.create_source("mysql_sales", "mysql", source_config)
        
        if source_id and destination_id:
            # Recreate connection with proper sync modes
            connection_id = client.recreate_connection_with_sync_modes(
                source_id, destination_id, "mysql_sales_to_bronze", mysql_source['config']
            )
            
            if connection_id:
                print("🎯 MySQL connection recreated with correct sync modes!")
                context['task_instance'].xcom_push(key='mysql_connection_id', value=connection_id)
            else:
                print("❌ Failed to recreate MySQL connection")
    
    # Process other enabled sources
    processed_sources = []
    for source in config['sources']:
        if source['enabled'] and source['name'] != 'mysql_sales':
            try:
                source_config = prepare_source_config(source)
                source_id = client.create_source(source['name'], source['type'], source_config)
                if source_id:
                    processed_sources.append(source['name'])
                    print(f"✅ {source['name']} source ready")
            except Exception as e:
                print(f"⚠️ Skipping {source['name']}: {e}")
    
    context['task_instance'].xcom_push(key='processed_sources', value=processed_sources)
    print(f"✅ Prerequisites complete: {len(processed_sources) + 1} sources ready")


def trigger_all_syncs(**context):
    """Trigger syncs for all connections"""
    client = AirbyteClient()
    connections = client.list_connections()
    
    if not connections:
        print("⚠️ No connections found")
        return
    
    sync_results = []
    for connection in connections:
        connection_id = connection['connectionId']
        name = connection['name']
        
        try:
            job = client.trigger_sync(connection_id)
            if job:
                sync_results.append({
                    'connection_name': name,
                    'job_id': job.get('jobId'),
                    'status': job.get('status', 'triggered')
                })
                print(f"✅ Sync triggered for {name}")
        except Exception as e:
            print(f"❌ Failed to trigger {name}: {e}")
    
    context['task_instance'].xcom_push(key='sync_results', value=sync_results)
    return sync_results


def monitor_syncs(**context):
    """Monitor sync progress"""
    client = AirbyteClient()
    sync_results = context['task_instance'].xcom_pull(key='sync_results') or []
    
    if not sync_results:
        print("⚠️ No syncs to monitor")
        return
    
    print(f"🔄 Monitoring {len(sync_results)} syncs...")
    
    for result in sync_results:
        if result.get('job_id'):
            job_id = result['job_id']
            name = result['connection_name']
            
            # Simple monitoring - check status a few times
            for i in range(5):
                job_status = client.get_job_status(job_id)
                if job_status:
                    status = job_status.get('status', 'unknown')
                    print(f"📊 {name}: {status}")
                    
                    if status in ['succeeded', 'failed', 'cancelled']:
                        break
                
                time.sleep(10)
    
    print("✅ Monitoring complete")


# DAG Definition
default_args = {
    'owner': 'data-team',
    'depends_on_past': False,
    'start_date': datetime(2025, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=2)
}

dag = DAG(
    'complete_airbyte_pipeline',
    default_args=default_args,
    description='Complete self-contained Airbyte pipeline with sync mode fixes',
    schedule=None,
    catchup=False,
    tags=['airbyte', 'complete', 'automated']
)

# Tasks
setup_task = PythonOperator(
    task_id='setup_prerequisites',
    python_callable=setup_prerequisites,
    dag=dag
)

trigger_task = PythonOperator(
    task_id='trigger_all_syncs',
    python_callable=trigger_all_syncs,
    dag=dag
)

monitor_task = PythonOperator(
    task_id='monitor_syncs',
    python_callable=monitor_syncs,
    dag=dag
)

# Dependencies
setup_task >> trigger_task >> monitor_task