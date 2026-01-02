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
                return source["sourceId"]
        
        print(f"Creating new source: {name}")
        source_definitions = {
            "mysql": "435bb9a5-7887-4809-aa58-28c27df0d7ad",
            "postgresql": "decd338e-5647-4c0b-adf4-da0e75f5a750",
            "mongodb": "b2e713cd-cc36-4c0a-b5bd-b47cb8a0561e",
            "csv": "778daa7c-feaf-4db6-96f3-70fd645acc77"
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
    
    def create_connection(self, source_id: str, destination_id: str, name: str) -> Optional[str]:
        """Create connection between source and destination using internal API (idempotent)"""
        # Check if connection already exists
        existing_connections = self.list_connections()
        for conn in existing_connections:
            if (conn.get("sourceId") == source_id and 
                conn.get("destinationId") == destination_id):
                print(f"Connection {name} already exists with ID: {conn['connectionId']}")
                return conn["connectionId"]
        
        # Get source schema first
        schema_response = requests.post(f"{self.internal_base_url}/sources/discover_schema", 
                                      json={"sourceId": source_id})
        if schema_response.status_code != 200:
            raise Exception(f"Failed to discover schema: {schema_response.text}")
        
        catalog = schema_response.json()["catalog"]
        
        # Configure all streams for sync
        sync_catalog = {
            "streams": [
                {
                    "stream": stream["stream"],
                    "config": {
                        "syncMode": "full_refresh",
                        "destinationSyncMode": "overwrite",
                        "selected": True
                    }
                }
                for stream in catalog["streams"]
            ]
        }
        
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