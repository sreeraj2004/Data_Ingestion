#!/usr/bin/env python3

import requests
import json

# Airbyte API configuration
AIRBYTE_HOST = "localhost"
AIRBYTE_PORT = "8000"
BASE_URL = f"http://{AIRBYTE_HOST}:{AIRBYTE_PORT}/api/v1"

def get_connections():
    """Get all connections"""
    try:
        response = requests.post(f"{BASE_URL}/connections/list", json={})
        if response.status_code == 200:
            return response.json().get('connections', [])
        else:
            print(f"Failed to get connections: {response.status_code}")
            return []
    except Exception as e:
        print(f"Error getting connections: {e}")
        return []

def check_connection_sync_modes(connection_id):
    """Check sync modes for a specific connection"""
    try:
        response = requests.post(f"{BASE_URL}/connections/get", json={"connectionId": connection_id})
        if response.status_code == 200:
            connection = response.json()
            catalog = connection.get('syncCatalog', {})
            streams = catalog.get('streams', [])
            
            print(f"\nConnection: {connection.get('name', 'Unknown')}")
            print(f"Connection ID: {connection_id}")
            print(f"Status: {connection.get('status', 'Unknown')}")
            
            for stream in streams:
                stream_config = stream.get('config', {})
                stream_name = stream.get('stream', {}).get('name', 'Unknown')
                sync_mode = stream_config.get('syncMode', 'Unknown')
                dest_sync_mode = stream_config.get('destinationSyncMode', 'Unknown')
                cursor_field = stream_config.get('cursorField', [])
                primary_key = stream_config.get('primaryKey', [])
                
                print(f"  Stream: {stream_name}")
                print(f"    Sync Mode: {sync_mode}")
                print(f"    Destination Sync Mode: {dest_sync_mode}")
                print(f"    Cursor Field: {cursor_field}")
                print(f"    Primary Key: {primary_key}")
                
        else:
            print(f"Failed to get connection details: {response.status_code}")
    except Exception as e:
        print(f"Error checking connection: {e}")

def main():
    print("Checking Airbyte connections and sync modes...")
    
    connections = get_connections()
    if not connections:
        print("No connections found!")
        return
    
    # Look for MySQL connection
    mysql_connections = [conn for conn in connections if 'mysql' in conn.get('name', '').lower()]
    
    if mysql_connections:
        for conn in mysql_connections:
            check_connection_sync_modes(conn['connectionId'])
    else:
        print("No MySQL connections found!")
        print("Available connections:")
        for conn in connections:
            print(f"  - {conn.get('name', 'Unknown')} ({conn.get('connectionId', 'Unknown')})")

if __name__ == "__main__":
    main()