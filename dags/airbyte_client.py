"""
Complete Airbyte API Client
"""
import requests
import json
import os
from typing import Dict, Any, Optional


class AirbyteClient:
    def __init__(self):
        self.public_base_url = "http://host.docker.internal:8000/api/public/v1"
        self.internal_base_url = "http://host.docker.internal:8000/api/v1"
        self.workspace_id = "9d8c6b20-215f-4c7e-a0fd-b82955e621f4"
        # No authentication needed for local Airbyte
        self.access_token = None
        print(f"✅ Using Airbyte without authentication (local mode)")
    
    @property
    def headers(self):
        """Get headers - no auth needed for local Airbyte"""
        return {"Content-Type": "application/json"}
    
    def list_destinations(self) -> list:
        """List existing destinations using public API"""
        try:
            url = f"{self.public_base_url}/destinations?workspaceId={self.workspace_id}"
            print(f"Calling: {url}")
            response = requests.get(url, headers=self.headers)
            print(f"List destinations response: {response.status_code}")
            if response.status_code == 200:
                data = response.json().get("data", [])
                print(f"Found {len(data)} destinations: {[d.get('name') for d in data]}")
                return data
            else:
                print(f"API error: {response.text}")
        except Exception as e:
            print(f"Error listing destinations: {e}")
        return []
    
    def list_connections(self) -> list:
        """List existing connections using public API"""
        try:
            response = requests.get(f"{self.public_base_url}/connections?workspaceId={self.workspace_id}", headers=self.headers)
            print(f"List connections response: {response.status_code} - {response.text[:200]}")
            if response.status_code == 200:
                return response.json().get("data", [])
        except Exception as e:
            print(f"Error listing connections: {e}")
        return []
    
    def create_source(self, name: str, source_type: str, config: Dict[str, Any]) -> Optional[str]:
        """Create a source connector using internal API (idempotent)"""
        # Check if source already exists
        print(f"Checking for existing source: {name}")
        existing_sources = self.list_sources()
        for source in existing_sources:
            if source.get("name") == name:
                print(f"Source {name} already exists with ID: {source['sourceId']}")
                
                # Check if configuration has changed
                existing_config = source.get('configuration', {})
                if existing_config.get('url') != config.get('url'):
                    print(f"Configuration changed for {name}, updating source...")
                    # Delete old source and recreate with new config
                    try:
                        delete_response = requests.post(f"{self.internal_base_url}/sources/delete", 
                                                       json={"sourceId": source['sourceId']})
                        print(f"Deleted old source: {delete_response.status_code}")
                        # Continue to create new source below
                        break
                    except Exception as e:
                        print(f"Failed to delete old source: {e}")
                        return source["sourceId"]  # Return existing if delete fails
                else:
                    return source["sourceId"]
        
        print(f"Creating new source: {name}")
        source_definitions = {
            "mysql": "435bb9a5-7887-4809-aa58-28c27df0d7ad",
            "postgresql": "decd338e-5647-4c0b-adf4-da0e75f5a750",
            "mongodb": "b2e713cd-cc36-4c0a-b5bd-b47cb8a0561e",
            "csv": "778daa7c-feaf-4db6-96f3-70fd645acc77",
            "json": "778daa7c-feaf-4db6-96f3-70fd645acc77",  # File connector
            "public_apis": "a4617b39-3c14-44cd-a2eb-6e720f269235"
        }
        
        payload = {
            "workspaceId": self.workspace_id,
            "name": name,
            "sourceDefinitionId": source_definitions.get(source_type),
            "connectionConfiguration": config
        }
        
        try:
            response = requests.post(f"{self.internal_base_url}/sources/create", json=payload)
            print(f"Source creation response: {response.status_code} - {response.text}")
            if response.status_code == 200:
                return response.json()["sourceId"]
            else:
                raise Exception(f"Source creation failed: {response.status_code} - {response.text}")
        except Exception as e:
            print(f"Error creating source {name}: {e}")
            raise
    
    def create_destination(self, name: str, config: Dict[str, Any], source_type: str = "data") -> Optional[str]:
        """Create S3 destination connector using internal API (idempotent)"""
        # Check if destination already exists
        print(f"Checking for existing destination: {name}")
        existing_destinations = self.list_destinations()
        for dest in existing_destinations:
            if dest.get("name") == name:
                print(f"Destination {name} already exists with ID: {dest['destinationId']}")
                
                # Update existing destination with dynamic source type
                print(f"🔄 Updating destination {name} with source type: {source_type}")
                try:
                    # Get current destination config
                    response = requests.post(f"{self.internal_base_url}/destinations/get", 
                                           json={"destinationId": dest['destinationId']})
                    if response.status_code == 200:
                        destination = response.json()
                        current_config = destination.get('connectionConfiguration', {})
                        
                        # Update s3_path_format with dynamic source type
                        current_config['s3_path_format'] = f"{source_type}/${{YEAR}}_${{MONTH}}_${{DAY}}/${{STREAM_NAME}}.parquet"
                        
                        # Update destination
                        update_payload = {
                            "destinationId": dest['destinationId'],
                            "connectionConfiguration": current_config,
                            "name": destination['name'],
                            "destinationDefinitionId": destination['destinationDefinitionId']
                        }
                        
                        update_response = requests.post(f"{self.internal_base_url}/destinations/update", json=update_payload)
                        if update_response.status_code == 200:
                            print(f"✅ Updated destination path format for {source_type}")
                        else:
                            print(f"⚠️ Failed to update destination: {update_response.status_code}")
                except Exception as e:
                    print(f"⚠️ Error updating destination: {e}")
                
                return dest["destinationId"]
        
        print(f"Creating new destination: {name} for source type: {source_type}")
        s3_definition_id = "4816b78f-1489-44c1-9060-4b19d5fa9362"
        
        # Set dynamic source type in path format
        config['s3_path_format'] = f"{source_type}/${{YEAR}}_${{MONTH}}_${{DAY}}/${{STREAM_NAME}}.parquet"
        
        payload = {
            "workspaceId": self.workspace_id,
            "name": name,
            "destinationDefinitionId": s3_definition_id,
            "connectionConfiguration": config
        }
        
        try:
            response = requests.post(f"{self.internal_base_url}/destinations/create", json=payload)
            print(f"Response status: {response.status_code}")
            print(f"Response: {response.text}")
            if response.status_code == 200:
                return response.json()["destinationId"]
            else:
                raise Exception(f"Destination creation failed: {response.status_code} - {response.text}")
        except Exception as e:
            print(f"Error creating destination {name}: {e}")
            raise
    
    def create_connection(self, source_id: str, destination_id: str, name: str, source_config: dict = None, source_type: str = "data") -> Optional[str]:
        """Create connection between source and destination using internal API (idempotent)"""
        # Check if connection already exists
        existing_connections = self.list_connections()
        for conn in existing_connections:
            if (conn.get("sourceId") == source_id and 
                conn.get("destinationId") == destination_id):
                print(f"Connection {name} already exists with ID: {conn['connectionId']}")
                
                # FORCE UPDATE: Always update the connection with our sync catalog logic
                print(f"🔄 Updating connection {name} with new sync catalog configuration")
                
                # Get schema and configure sync catalog
                try:
                    schema_response = requests.post(f"{self.internal_base_url}/sources/discover_schema", 
                                                  json={"sourceId": source_id}, timeout=30)
                    
                    if schema_response.status_code == 200:
                        catalog = schema_response.json()["catalog"]
                        print(f"Schema discovery successful for {name}")
                    else:
                        print(f"Schema discovery failed for {name}, using fallback")
                        catalog = self._create_fallback_catalog(name)
                        
                except Exception as e:
                    print(f"Schema discovery error for {name}: {e}, using fallback")
                    catalog = self._create_fallback_catalog(name)
                
                # Configure streams with our logic
                sync_catalog = self._configure_sync_catalog(catalog, source_config, name)
                
                # Update the connection
                update_payload = {
                    "connectionId": conn['connectionId'],
                    "sourceId": source_id,
                    "destinationId": destination_id,
                    "name": name,
                    "namespaceDefinition": "source",
                    "status": "active",
                    "syncCatalog": sync_catalog
                }
                
                try:
                    # Use the web_backend API for connection updates
                    update_response = requests.post(f"{self.internal_base_url}/web_backend/connections/update", json=update_payload)
                    if update_response.status_code == 200:
                        print(f"✅ Connection {name} updated successfully with new sync modes")
                        print(f"📊 Updated sync catalog: {len(sync_catalog['streams'])} streams configured")
                    else:
                        print(f"⚠️ Failed to update connection: {update_response.status_code} - {update_response.text}")
                        # Try alternative API endpoint
                        try:
                            alt_response = requests.patch(f"{self.internal_base_url}/connections/{conn['connectionId']}", json={"syncCatalog": sync_catalog})
                            if alt_response.status_code == 200:
                                print(f"✅ Connection updated via alternative endpoint")
                            else:
                                print(f"⚠️ Alternative update also failed: {alt_response.status_code}")
                        except Exception as alt_e:
                            print(f"⚠️ Alternative update error: {alt_e}")
                except Exception as e:
                    print(f"⚠️ Error updating connection: {e}")
                
                return conn["connectionId"]
        
        # Try to get source schema first
        try:
            schema_response = requests.post(f"{self.internal_base_url}/sources/discover_schema", 
                                          json={"sourceId": source_id}, timeout=30)
            
            if schema_response.status_code == 200:
                catalog = schema_response.json()["catalog"]
                print(f"Schema discovery successful for {name}")
            else:
                print(f"Schema discovery failed for {name}, using fallback")
                # Create fallback catalog for file-based sources
                catalog = self._create_fallback_catalog(name)
                
        except Exception as e:
            print(f"Schema discovery error for {name}: {e}, using fallback")
            catalog = self._create_fallback_catalog(name)
        
        # Configure streams based on source configuration
        sync_catalog = self._configure_sync_catalog(catalog, source_config, name)
        
        payload = {
            "sourceId": source_id,
            "destinationId": destination_id,
            "name": name,
            "namespaceDefinition": "source",
            "status": "active",
            "syncCatalog": sync_catalog
        }
        
        try:
            response = requests.post(f"{self.internal_base_url}/connections/create", json=payload)
            if response.status_code == 200:
                return response.json()["connectionId"]
            else:
                raise Exception(f"Connection creation failed: {response.status_code} - {response.text}")
        except Exception as e:
            print(f"Error creating connection {name}: {e}")
            raise
    
    def _configure_sync_catalog(self, catalog: dict, source_config: dict = None, source_name: str = None) -> dict:
        """Configure sync catalog based on source configuration and load modes"""
        streams = []
        
        print(f"🔧 Configuring sync catalog with {len(catalog['streams'])} streams")
        
        for stream in catalog["streams"]:
            stream_name = stream["stream"]["name"]
            
            # Check if this is the first sync for this source
            is_first_sync = self._is_first_sync(source_name, stream_name)
            
            # Default sync configuration
            sync_mode = "full_refresh"
            destination_sync_mode = "overwrite"
            cursor_field = []
            primary_key = []
            
            print(f"📋 Processing stream: {stream_name} (first_sync: {is_first_sync})")
            
            # Check if we have table-specific configuration
            if source_config and "tables" in source_config:
                table_config = next((t for t in source_config["tables"] if t["name"] == stream_name), None)
                if table_config:
                    print(f"  📝 Found table config for {stream_name}: {table_config}")
                    
                    # Force full_refresh on first sync, then use configured mode
                    if is_first_sync:
                        sync_mode = "full_refresh"
                        destination_sync_mode = "overwrite"
                        print(f"  🎆 FIRST SYNC - forcing full_refresh mode")
                    elif table_config.get("sync_mode") == "incremental":
                        sync_mode = "incremental"
                        destination_sync_mode = "append_dedup" if table_config.get("primary_key") else "append"
                        cursor_field = [table_config.get("cursor_field")] if table_config.get("cursor_field") else []
                        print(f"  🔄 SUBSEQUENT SYNC - using incremental mode with cursor: {cursor_field}")
                    else:
                        print(f"  🔄 SUBSEQUENT SYNC - using full_refresh mode")
                    
                    # Set primary key if specified
                    if table_config.get("primary_key"):
                        primary_key = table_config["primary_key"] if isinstance(table_config["primary_key"], list) else [table_config["primary_key"]]
                        print(f"  🔑 Primary key: {primary_key}")
                else:
                    print(f"  ⚠️ No table config found for {stream_name}, using defaults")
            else:
                # Check source-level load_mode for sources without table config
                if source_config and not is_first_sync:
                    source_load_mode = source_config.get('load_mode', 'full')
                    if source_load_mode == 'incremental':
                        sync_mode = "incremental"
                        destination_sync_mode = "append"
                        print(f"  🔄 Using source-level incremental mode")
                print(f"  ⚠️ No source config provided, using defaults")
            
            stream_config = {
                "stream": stream["stream"],
                "config": {
                    "syncMode": sync_mode,
                    "destinationSyncMode": destination_sync_mode,
                    "selected": True
                }
            }
            
            # Add cursor field for incremental sync
            if cursor_field:
                stream_config["config"]["cursorField"] = cursor_field
            
            # Add primary key for deduplication (correct format)
            if primary_key:
                # Primary key should be an array of arrays for compound keys
                if isinstance(primary_key, list) and len(primary_key) > 0:
                    # If it's already a list of strings, wrap each in its own array
                    if isinstance(primary_key[0], str):
                        stream_config["config"]["primaryKey"] = [[key] for key in primary_key]
                    else:
                        stream_config["config"]["primaryKey"] = primary_key
                else:
                    stream_config["config"]["primaryKey"] = [[primary_key]]
            
            print(f"  ✅ Final config: syncMode={sync_mode}, destMode={destination_sync_mode}")
            streams.append(stream_config)
        
        print(f"🎯 Sync catalog configured with {len(streams)} streams")
        return {"streams": streams}
    
    def _is_first_sync(self, source_name: str, stream_name: str) -> bool:
        """Check if this is the first sync for a source/stream combination"""
        # For existing connections that are being recreated, always return False
        # This ensures we use the configured sync modes from YAML
        return False
    
    def _create_fallback_catalog(self, connection_name: str) -> dict:
        """Create a fallback catalog for file-based sources when schema discovery fails"""
        # Extract dataset name from connection name
        if "json" in connection_name.lower():
            stream_name = "user_data"
            schema = {
                "type": "object",
                "properties": {
                    "id": {"type": "integer"},
                    "name": {"type": "string"},
                    "email": {"type": "string"},
                    "data": {"type": "object"}
                }
            }
        elif "csv" in connection_name.lower():
            stream_name = "finance_data"
            schema = {
                "type": "object",
                "properties": {
                    "column1": {"type": "string"},
                    "column2": {"type": "string"},
                    "data": {"type": "string"}
                }
            }
        else:
            stream_name = "data"
            schema = {
                "type": "object",
                "properties": {
                    "data": {"type": "string"}
                }
            }
        
        return {
            "streams": [{
                "stream": {
                    "name": stream_name,
                    "jsonSchema": schema,
                    "supportedSyncModes": ["full_refresh"]
                }
            }]
        }
    
    def list_sources(self) -> list:
        """List existing sources using public API"""
        try:
            url = f"{self.public_base_url}/sources?workspaceId={self.workspace_id}"
            print(f"Calling: {url}")
            response = requests.get(url, headers=self.headers)
            print(f"List sources response: {response.status_code}")
            if response.status_code == 200:
                data = response.json().get("data", [])
                print(f"Found {len(data)} sources: {[s.get('name') for s in data]}")
                return data
            else:
                print(f"API error: {response.text}")
        except Exception as e:
            print(f"Error listing sources: {e}")
        return []
    
    def discover_schema(self, source_id: str) -> Optional[Dict[str, Any]]:
        """Discover schema for a source"""
        try:
            response = requests.post(f"{self.internal_base_url}/sources/discover_schema", 
                                   json={"sourceId": source_id})
            if response.status_code == 200:
                return response.json()
            else:
                print(f"Schema discovery failed: {response.text}")
        except Exception as e:
            print(f"Error discovering schema: {e}")
        return None
    
    def get_job_status(self, job_id: str) -> Optional[Dict[str, Any]]:
        """Get detailed job status and logs"""
        try:
            response = requests.get(f"{self.public_base_url}/jobs/{job_id}", headers=self.headers)
            if response.status_code == 200:
                return response.json()
            else:
                print(f"Failed to get job status: {response.status_code}")
        except Exception as e:
            print(f"Error getting job status: {e}")
        return None
    
    def get_job_logs(self, job_id: str) -> Optional[Dict[str, Any]]:
        """Get job logs for real-time monitoring"""
        try:
            response = requests.get(f"{self.public_base_url}/jobs/{job_id}/logs", headers=self.headers)
            if response.status_code == 200:
                return response.json()
            else:
                print(f"Failed to get job logs: {response.status_code}")
        except Exception as e:
            print(f"Error getting job logs: {e}")
        return None
    
    def monitor_sync_realtime(self, connection_id: str, connection_name: str = None, poll_interval: int = 10, max_duration: int = 1800) -> Dict[str, Any]:
        """Monitor sync job in real-time with live updates"""
        import time
        from datetime import datetime, timedelta
        
        print(f"🔄 Starting real-time monitoring for connection: {connection_id}")
        
        # Try to trigger sync, but handle already running case
        job_response = self.trigger_sync(connection_id)
        job_id = None
        
        if job_response and job_response.get('status') == 'already_running':
            # Find the running job for this connection
            print(f"🔄 Sync already running, finding active job...")
            job_id = self._find_running_job(connection_id)
            if not job_id:
                print(f"⚠️ Could not find running job for connection {connection_id}")
                return {'status': 'failed', 'error': 'Could not find running job'}
        elif job_response and 'jobId' in job_response:
            job_id = job_response['jobId']
        else:
            return {'status': 'failed', 'error': 'Failed to trigger sync'}
        
        start_time = datetime.now()
        end_time = start_time + timedelta(seconds=max_duration)
        
        print(f"📊 Monitoring Job ID: {job_id}")
        print(f"⏰ Max monitoring duration: {max_duration//60} minutes")
        print(f"🔄 Polling every {poll_interval} seconds")
        print("" + "="*50)
        
        last_status = None
        records_synced = 0
        
        while datetime.now() < end_time:
            job_status = self.get_job_status(job_id)
            
            if job_status:
                current_status = job_status.get('status', 'unknown')
                
                # Show status changes
                if current_status != last_status:
                    timestamp = datetime.now().strftime('%H:%M:%S')
                    print(f"[{timestamp}] 📈 Status: {current_status.upper()}")
                    last_status = current_status
                
                # Show progress details
                if 'job' in job_status:
                    job_info = job_status['job']
                    
                    # Extract sync stats
                    if 'syncStats' in job_info:
                        stats = job_info['syncStats']
                        new_records = stats.get('recordsCommitted', 0)
                        
                        if new_records != records_synced:
                            records_synced = new_records
                            timestamp = datetime.now().strftime('%H:%M:%S')
                            print(f"[{timestamp}] 📊 Records synced: {records_synced:,}")
                    
                    # Show stream progress
                    if 'streams' in job_info:
                        for stream in job_info['streams']:
                            stream_name = stream.get('streamName', 'unknown')
                            stream_status = stream.get('status', 'unknown')
                            records = stream.get('recordsCommitted', 0)
                            
                            if records > 0:
                                timestamp = datetime.now().strftime('%H:%M:%S')
                                print(f"[{timestamp}] 🔹 {stream_name}: {records:,} records ({stream_status})")
                
                # Check if job completed
                if current_status in ['succeeded', 'failed', 'cancelled']:
                    timestamp = datetime.now().strftime('%H:%M:%S')
                    duration = datetime.now() - start_time
                    conn_info = f"{connection_name} ({connection_id})" if connection_name else connection_id
                    
                    if current_status == 'succeeded':
                        print(f"[{timestamp}] ✅ {conn_info} Sync completed successfully!")
                        print(f"📊 Total records synced: {records_synced:,}")
                        print(f"⏱️ Duration: {duration}")
                    else:
                        print(f"[{timestamp}] ❌ {conn_info} Sync {current_status}")
                    
                    return {
                        'status': current_status,
                        'job_id': job_id,
                        'records_synced': records_synced,
                        'duration': str(duration)
                    }
            
            time.sleep(poll_interval)
        
        print(f"⏰ Monitoring timeout reached ({max_duration//60} minutes)")
        return {
            'status': 'timeout',
            'job_id': job_id,
            'records_synced': records_synced,
            'duration': str(datetime.now() - start_time)
        }
    
    def _find_running_job(self, connection_id: str) -> Optional[str]:
        """Find the currently running job for a connection"""
        try:
            # List recent jobs for the connection
            response = requests.get(f"{self.public_base_url}/jobs?connectionId={connection_id}&limit=10", headers=self.headers)
            if response.status_code == 200:
                jobs = response.json().get('data', [])
                # Find the most recent running job
                for job in jobs:
                    if job.get('status') in ['running', 'pending']:
                        return job.get('jobId')
        except Exception as e:
            print(f"Error finding running job: {e}")
        return None
    
    def delete_connection(self, connection_id: str) -> bool:
        """Delete a connection using internal API"""
        try:
            payload = {"connectionId": connection_id}
            response = requests.post(f"{self.internal_base_url}/connections/delete", json=payload)
            print(f"Delete connection response: {response.status_code}")
            if response.status_code == 200:
                return True
            else:
                print(f"Failed to delete connection: {response.text}")
                return False
        except Exception as e:
            print(f"Error deleting connection {connection_id}: {e}")
            return False
    
    def trigger_sync(self, connection_id: str) -> Optional[Dict[str, Any]]:
        """Trigger a sync for a connection using public API"""
        payload = {
            "connectionId": connection_id,
            "jobType": "sync"
        }
        try:
            print(f"Triggering sync for connection {connection_id}")
            response = requests.post(f"{self.public_base_url}/jobs", json=payload, headers=self.headers)
            print(f"Sync trigger response: {response.status_code} - {response.text}")
            if response.status_code == 200:
                return response.json()
            elif response.status_code == 409:
                # Sync already running - this is OK
                print(f"⚠️ Sync already running for {connection_id} - skipping")
                return {"status": "already_running"}
            else:
                print(f"❌ Failed to trigger sync: {response.text}")
                raise Exception(f"Sync trigger failed with status {response.status_code}: {response.text}")
        except Exception as e:
            print(f"❌ Error triggering sync for connection {connection_id}: {e}")
            raise