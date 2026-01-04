#!/usr/bin/env python3
"""
Fix Airbyte sync modes based on YAML configuration
"""
import requests
import yaml
import json

def load_config():
    with open('pipeline-config.yaml', 'r') as f:
        return yaml.safe_load(f)

def fix_sync_modes_from_yaml():
    # Load YAML config
    config = load_config()
    mysql_config = None
    
    for source in config['sources']:
        if source['name'] == 'mysql_sales':
            mysql_config = source['config']
            break
    
    if not mysql_config:
        print("❌ MySQL config not found in YAML")
        return
    
    print("📋 Found MySQL config with tables:")
    for table in mysql_config['tables']:
        sync_mode = table.get('sync_mode', 'full_refresh')
        print(f"  - {table['name']}: {sync_mode}")
    
    # Get current connection
    conn_id = "dbd4633d-ece6-4ec6-8751-bfc611ff5aae"
    
    response = requests.post(
        "http://localhost:8000/api/v1/web_backend/connections/get",
        json={"connectionId": conn_id},
        headers={"Content-Type": "application/json"}
    )
    
    if response.status_code != 200:
        print(f"❌ Failed to get connection: {response.text}")
        return
    
    conn_data = response.json()
    print("✅ Got connection data")
    
    # Update sync catalog based on YAML config
    for stream in conn_data["syncCatalog"]["streams"]:
        stream_name = stream["stream"]["name"]
        
        # Find table config in YAML
        table_config = None
        for table in mysql_config['tables']:
            if table['name'] == stream_name:
                table_config = table
                break
        
        if not table_config:
            print(f"⚠️ No config found for {stream_name}, skipping")
            continue
            
        # Apply sync mode from YAML
        sync_mode = table_config.get('sync_mode', 'full_refresh')
        if sync_mode == 'incremental':
            stream["config"] = {
                "syncMode": "incremental",
                "destinationSyncMode": "append_dedup",
                "cursorField": [table_config.get('cursor_field')],
                "primaryKey": [[pk] for pk in table_config.get('primary_key', [])],
                "selected": True
            }
            print(f"✅ {stream_name} → incremental (cursor: {table_config.get('cursor_field', 'N/A')})")
            
        elif sync_mode == 'full_refresh':
            stream["config"] = {
                "syncMode": "full_refresh", 
                "destinationSyncMode": "overwrite",
                "selected": True
            }
            print(f"✅ {stream_name} → full_refresh")
    
    # Update connection
    update_response = requests.post(
        "http://localhost:8000/api/v1/web_backend/connections/update",
        json=conn_data,
        headers={"Content-Type": "application/json"}
    )
    
    if update_response.status_code == 200:
        print("🎯 Connection updated successfully based on YAML config!")
        print("🔄 Refresh Airbyte UI to see the changes")
    else:
        print(f"❌ Update failed: {update_response.text}")

if __name__ == "__main__":
    fix_sync_modes_from_yaml()