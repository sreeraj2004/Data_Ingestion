#!/usr/bin/env python3

import requests
import json
import os

WORKSPACE_ID = os.getenv('AIRBYTE_WORKSPACE_ID', '9d8c6b20-215f-4c7e-a0fd-b82955e621f4')
BASE_URL = "http://localhost:8000/api/v1"

def get_connections():
    try:
        payload = {"workspaceId": WORKSPACE_ID}
        response = requests.post(f"{BASE_URL}/connections/list", json=payload)
        if response.status_code == 200:
            return response.json().get('connections', [])
        return []
    except Exception as e:
        print(f"Error: {e}")
        return []

def fix_mysql_sync_modes():
    connections = get_connections()
    mysql_conn = None
    for conn in connections:
        if 'mysql' in conn.get('name', '').lower():
            mysql_conn = conn
            break
    
    if not mysql_conn:
        print("❌ No MySQL connection found!")
        return False
    
    print(f"🔧 Fixing MySQL connection: {mysql_conn['name']}")
    
    # Get connection details
    response = requests.post(f"{BASE_URL}/connections/get", 
                           json={"connectionId": mysql_conn['connectionId']})
    if response.status_code != 200:
        print(f"❌ Failed to get connection: {response.status_code}")
        return False
    
    connection = response.json()
    catalog = connection.get('syncCatalog', {})
    streams = catalog.get('streams', [])
    
    # Fix sync modes with proper destination sync modes
    for stream in streams:
        stream_name = stream.get('stream', {}).get('name', '')
        config = stream.get('config', {})
        
        if stream_name == 'orders':
            # Incremental with deduplication
            config['syncMode'] = 'incremental'
            config['destinationSyncMode'] = 'append_dedup'  # KEY: This deduplicates based on primary key
            config['cursorField'] = ['updated_at']
            config['primaryKey'] = [['order_id']]
            print(f"✅ {stream_name}: incremental + append_dedup")
            
        elif stream_name == 'customers':
            # Incremental with deduplication
            config['syncMode'] = 'incremental'
            config['destinationSyncMode'] = 'append_dedup'  # KEY: This deduplicates based on primary key
            config['cursorField'] = ['modified_date']
            config['primaryKey'] = [['customer_id']]
            print(f"✅ {stream_name}: incremental + append_dedup")
            
        elif stream_name == 'products':
            # Full refresh with overwrite
            config['syncMode'] = 'full_refresh'
            config['destinationSyncMode'] = 'overwrite'  # KEY: This replaces all data
            config['cursorField'] = []
            config['primaryKey'] = [['product_id']]
            print(f"✅ {stream_name}: full_refresh + overwrite")
    
    # Update connection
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
        print("\n🎉 SUCCESS! Sync modes fixed with proper destination modes:")
        print("   • orders/customers: incremental + append_dedup (deduplicates on primary key)")
        print("   • products: full_refresh + overwrite (replaces all data)")
        return True
    else:
        print(f"❌ Update failed: {response.status_code} - {response.text}")
        return False

if __name__ == "__main__":
    print("🔧 Fixing destination sync modes for proper incremental loading...")
    print("=" * 60)
    success = fix_mysql_sync_modes()
    if success:
        print("\n✨ Now your incremental loading should work correctly!")
        print("   - New/updated records will be appended")
        print("   - Duplicates will be removed based on primary key")
        print("   - Only changed data will be synced (based on cursor field)")
    else:
        print("\n❌ Failed to fix sync modes")