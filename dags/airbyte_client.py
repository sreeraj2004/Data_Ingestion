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
    
    def create_destination(self, name: str, config: Dict[str, Any]) -> Optional[str]:
        """Create S3 destination connector using internal API (idempotent)"""
        # Check if destination already exists
        print(f"Checking for existing destination: {name}")
        existing_destinations = self.list_destinations()
        for dest in existing_destinations:
            if dest.get("name") == name:
                print(f"Destination {name} already exists with ID: {dest['destinationId']}")
                return dest["destinationId"]
        
        print(f"Creating new destination: {name}")
        s3_definition_id = "4816b78f-1489-44c1-9060-4b19d5fa9362"
        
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
    
    def create_connection(self, source_id: str, destination_id: str, name: str, source_config: dict = None) -> Optional[str]:
        """Create connection between source and destination using internal API (idempotent)"""
        # Check if connection already exists
        existing_connections = self.list_connections()
        for conn in existing_connections:
            if (conn.get("sourceId") == source_id and 
                conn.get("destinationId") == destination_id):
                print(f"Connection {name} already exists with ID: {conn['connectionId']}")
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
        sync_catalog = self._configure_sync_catalog(catalog, source_config)
        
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
    
    def _configure_sync_catalog(self, catalog: dict, source_config: dict = None) -> dict:
        """Configure sync catalog based on source configuration and load modes"""
        streams = []
        
        for stream in catalog["streams"]:
            stream_name = stream["stream"]["name"]
            
            # Default sync configuration
            sync_mode = "full_refresh"
            destination_sync_mode = "overwrite"
            cursor_field = []
            primary_key = []
            
            # Check if we have table-specific configuration
            if source_config and "tables" in source_config:
                table_config = next((t for t in source_config["tables"] if t["name"] == stream_name), None)
                if table_config:
                    # Use table-specific sync mode
                    if table_config.get("sync_mode") == "incremental":
                        sync_mode = "incremental"
                        destination_sync_mode = "append_dedup" if table_config.get("primary_key") else "append"
                        cursor_field = [table_config.get("cursor_field")] if table_config.get("cursor_field") else []
                    
                    # Set primary key if specified
                    if table_config.get("primary_key"):
                        primary_key = table_config["primary_key"] if isinstance(table_config["primary_key"], list) else [table_config["primary_key"]]
            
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
            
            # Add primary key for deduplication
            if primary_key:
                stream_config["config"]["primaryKey"] = [primary_key]
            
            streams.append(stream_config)
        
        return {"streams": streams}
    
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