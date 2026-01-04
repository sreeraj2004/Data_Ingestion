#!/usr/bin/env python3

import requests
import json
import os

# Get workspace ID from environment or use default
WORKSPACE_ID = os.getenv('AIRBYTE_WORKSPACE_ID', '9d8c6b20-215f-4c7e-a0fd-b82955e621f4')
BASE_URL = "http://localhost:8000/api/v1"

def get_connections():
    """Get all connections with workspace ID"""
    try:
        payload = {"workspaceId": WORKSPACE_ID}
        response = requests.post(f"{BASE_URL}/connections/list", json=payload)
        if response.status_code == 200:
            return response.json().get('connections', [])
        else:
            print(f"Failed to get connections: {response.status_code} - {response.text}")
            return []
    except Exception as e:
        print(f"Error getting connections: {e}")
        return []

def update_mysql_connection():
    """Find and update MySQL connection with incremental sync modes"""
    connections = get_connections()
    
    mysql_conn = None
    for conn in connections:
        if 'mysql' in conn.get('name', '').lower():
            mysql_conn = conn
            break
    
    if not mysql_conn:
        print("No MySQL connection found!")
        return False
    
    print(f"Found MySQL connection: {mysql_conn['name']} ({mysql_conn['connectionId']})")
    
    # Get current connection details
    try:
        response = requests.post(f"{BASE_URL}/connections/get", 
                               json={"connectionId": mysql_conn['connectionId']})
        if response.status_code != 200:
            print(f"Failed to get connection details: {response.status_code}")
            return False
        
        connection = response.json()
        catalog = connection.get('syncCatalog', {})
        streams = catalog.get('streams', [])
        
        # Update sync modes
        updated = False
        for stream in streams:
            stream_name = stream.get('stream', {}).get('name', '')
            config = stream.get('config', {})
            
            if stream_name == 'orders':
                config['syncMode'] = 'incremental'
                config['destinationSyncMode'] = 'append_dedup'
                config['cursorField'] = ['updated_at']
                config['primaryKey'] = [['order_id']]
                updated = True
                print(f"Updated {stream_name} to incremental")
                
            elif stream_name == 'customers':
                config['syncMode'] = 'incremental'
                config['destinationSyncMode'] = 'append_dedup'
                config['cursorField'] = ['modified_date']
                config['primaryKey'] = [['customer_id']]
                updated = True
                print(f"Updated {stream_name} to incremental")
                
            elif stream_name == 'products':
                config['syncMode'] = 'full_refresh'
                config['destinationSyncMode'] = 'overwrite'
                config['cursorField'] = []
                config['primaryKey'] = [['product_id']]
                updated = True
                print(f"Updated {stream_name} to full_refresh")
        
        if not updated:
            print("No streams found to update")
            return False
        
        # Update the connection
        update_payload = {
            "connectionId": mysql_conn['connectionId'],
            "syncCatalog": catalog,
            "name": connection['name'],
            "namespaceDefinition": connection['namespaceDefinition'],
            "namespaceFormat": connection.get('namespaceFormat', ''),
            "prefix": connection.get('prefix', ''),
            "scheduleType": connection.get('scheduleType', 'manual'),
            "status": connection['status']
        }
        
        response = requests.post(f"{BASE_URL}/connections/update", json=update_payload)
        if response.status_code == 200:
            print("✅ Successfully updated MySQL connection sync modes!")
            return True
        else:
            print(f"❌ Failed to update connection: {response.status_code} - {response.text}")
            return False
            
    except Exception as e:
        print(f"Error updating connection: {e}")
        return False

if __name__ == "__main__":
    print("Forcing incremental sync modes for MySQL connection...")
    success = update_mysql_connection()
    if success:
        print("\n🎉 Incremental sync modes applied successfully!")
        print("Now trigger a sync to see incremental loading in action.")
    else:
        print("\n❌ Failed to apply incremental sync modes.")