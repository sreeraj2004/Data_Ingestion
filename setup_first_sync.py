#!/usr/bin/env python3

import requests
import json
import os

WORKSPACE_ID = os.getenv('AIRBYTE_WORKSPACE_ID', '9d8c6b20-215f-4c7e-a0fd-b82955e621f4')
BASE_URL = "http://localhost:8000/api/v1"

def check_sync_history(connection_id):
    """Check if connection has any successful syncs"""
    try:
        payload = {"configTypes": ["sync"], "configId": connection_id}
        response = requests.post(f"{BASE_URL}/jobs/list", json=payload)
        if response.status_code == 200:
            jobs = response.json().get('jobs', [])
            successful_jobs = [job for job in jobs if job.get('job', {}).get('status') == 'succeeded']
            return len(successful_jobs) > 0
        return False
    except Exception as e:
        print(f"Error checking sync history: {e}")
        return False

def set_first_sync_mode():
    """Set connection to full_refresh for first sync, incremental for subsequent"""
    try:
        # Get MySQL connection
        payload = {"workspaceId": WORKSPACE_ID}
        response = requests.post(f"{BASE_URL}/connections/list", json=payload)
        connections = response.json().get('connections', [])
        
        mysql_conn = None
        for conn in connections:
            if 'mysql' in conn.get('name', '').lower():
                mysql_conn = conn
                break
        
        if not mysql_conn:
            print("❌ No MySQL connection found!")
            return False
        
        connection_id = mysql_conn['connectionId']
        has_successful_syncs = check_sync_history(connection_id)
        
        print(f"🔍 Connection: {mysql_conn['name']}")
        print(f"📊 Has successful syncs: {has_successful_syncs}")
        
        # Get connection details
        response = requests.post(f"{BASE_URL}/connections/get", json={"connectionId": connection_id})
        connection = response.json()
        catalog = connection.get('syncCatalog', {})
        streams = catalog.get('streams', [])
        
        # Configure sync modes based on sync history
        for stream in streams:
            stream_name = stream.get('stream', {}).get('name', '')
            config = stream.get('config', {})
            
            if stream_name in ['orders', 'customers']:
                if not has_successful_syncs:
                    # FIRST SYNC - use full_refresh
                    config['syncMode'] = 'full_refresh'
                    config['destinationSyncMode'] = 'overwrite'
                    config['cursorField'] = []
                    config['primaryKey'] = []
                    print(f"🎆 {stream_name}: FIRST SYNC - full_refresh + overwrite")
                else:
                    # SUBSEQUENT SYNC - use incremental
                    config['syncMode'] = 'incremental'
                    config['destinationSyncMode'] = 'append_dedup'
                    if stream_name == 'orders':
                        config['cursorField'] = ['updated_at']
                        config['primaryKey'] = [['order_id']]
                    else:  # customers
                        config['cursorField'] = ['modified_date']
                        config['primaryKey'] = [['customer_id']]
                    print(f"🔄 {stream_name}: SUBSEQUENT SYNC - incremental + append_dedup")
            
            elif stream_name == 'products':
                # Always full refresh for products
                config['syncMode'] = 'full_refresh'
                config['destinationSyncMode'] = 'overwrite'
                config['cursorField'] = []
                config['primaryKey'] = [['product_id']]
                print(f"🔄 {stream_name}: ALWAYS full_refresh + overwrite")
        
        # Update connection
        update_payload = {
            "connectionId": connection_id,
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
            if not has_successful_syncs:
                print("\n🎆 FIRST SYNC MODE SET:")
                print("   • All tables will do FULL LOAD")
                print("   • Next sync will automatically switch to incremental")
            else:
                print("\n🔄 INCREMENTAL MODE SET:")
                print("   • orders/customers: incremental (only new/updated records)")
                print("   • products: full refresh (complete reload)")
            return True
        else:
            print(f"❌ Update failed: {response.status_code}")
            return False
            
    except Exception as e:
        print(f"Error: {e}")
        return False

if __name__ == "__main__":
    print("🔧 Setting up First Sync vs Incremental Sync Logic...")
    print("=" * 60)
    success = set_first_sync_mode()
    if success:
        print("\n✅ Sync mode configured correctly!")
        print("📋 Logic: First sync = Full Load, Subsequent syncs = Incremental")
    else:
        print("\n❌ Failed to configure sync modes")