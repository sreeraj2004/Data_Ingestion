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
    
    def create_source(self, name: str, source_type: str, config: Dict[str, Any]) -> Optional[str]:
        """Create a source connector using internal API"""
        source_definitions = {
            "mysql": "435bb9a5-7887-4809-aa58-28c27df0d7ad",
            "postgresql": "decd338e-5647-4c0b-adf4-da0e75f5a750",
            "mongodb": "b2e713cd-cc36-4c0a-b5bd-b47cb8a0561e"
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
        except Exception as e:
            print(f"Error creating source {name}: {e}")
        return None
    
    def create_destination(self, name: str, config: Dict[str, Any]) -> Optional[str]:
        """Create S3 destination connector using internal API"""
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
        except Exception as e:
            print(f"Error creating destination {name}: {e}")
        return None
    
    def create_connection(self, source_id: str, destination_id: str, name: str) -> Optional[str]:
        """Create connection between source and destination using internal API"""
        payload = {
            "sourceId": source_id,
            "destinationId": destination_id,
            "name": name,
            "namespaceDefinition": "source",
            "status": "active"
        }
        
        try:
            response = requests.post(f"{self.internal_base_url}/connections/create", json=payload)
            if response.status_code == 200:
                return response.json()["connectionId"]
        except Exception as e:
            print(f"Error creating connection {name}: {e}")
        return None
    
    def list_sources(self) -> list:
        """List existing sources using public API"""
        try:
            response = requests.get(f"{self.public_base_url}/sources?workspaceId={self.workspace_id}")
            if response.status_code == 200:
                return response.json().get("data", [])
        except Exception as e:
            print(f"Error listing sources: {e}")
        return []
