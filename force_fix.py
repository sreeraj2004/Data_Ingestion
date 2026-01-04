#!/usr/bin/env python3
import requests
import time

def force_fix_connection():
    conn_id = "dbd4633d-ece6-4ec6-8751-bfc611ff5aae"
    source_id = "022a84a8-45e9-4603-ae3c-42550e1cbcc2"
    
    print("🔄 Step 1: Refreshing source schema...")
    
    # Refresh schema
    refresh_response = requests.post(
        "http://localhost:8000/api/v1/sources/discover_schema",
        json={"sourceId": source_id},
        headers={"Content-Type": "application/json"}
    )
    
    if refresh_response.status_code != 200:
        print(f"❌ Schema refresh failed: {refresh_response.text}")
        return
    
    catalog = refresh_response.json()["catalog"]
    print("✅ Schema refreshed")
    
    print("🔄 Step 2: Building new sync catalog...")
    
    # Build sync catalog with correct modes
    streams = []
    for stream in catalog["streams"]:
        stream_name = stream["stream"]["name"]
        
        if stream_name == "customers":
            config = {
                "syncMode": "incremental",
                "destinationSyncMode": "append_dedup",
                "cursorField": ["modified_date"],
                "primaryKey": [["customer_id"]],
                "selected": True
            }
        elif stream_name == "orders":
            config = {
                "syncMode": "incremental", 
                "destinationSyncMode": "append_dedup",
                "cursorField": ["updated_at"],
                "primaryKey": [["order_id"]],
                "selected": True
            }
        elif stream_name == "products":
            config = {
                "syncMode": "full_refresh",
                "destinationSyncMode": "overwrite",
                "selected": True
            }
        else:
            config = {
                "syncMode": "full_refresh",
                "destinationSyncMode": "overwrite", 
                "selected": False
            }
        
        streams.append({
            "stream": stream["stream"],
            "config": config
        })
        print(f"  ✅ {stream_name}: {config['syncMode']}")
    
    print("🔄 Step 3: Updating connection...")
    
    # Get current connection
    get_response = requests.post(
        "http://localhost:8000/api/v1/web_backend/connections/get",
        json={"connectionId": conn_id},
        headers={"Content-Type": "application/json"}
    )
    
    if get_response.status_code != 200:
        print(f"❌ Failed to get connection: {get_response.text}")
        return
    
    conn_data = get_response.json()
    conn_data["syncCatalog"] = {"streams": streams}
    
    # Update connection
    update_response = requests.post(
        "http://localhost:8000/api/v1/web_backend/connections/update",
        json=conn_data,
        headers={"Content-Type": "application/json"}
    )
    
    if update_response.status_code == 200:
        print("🎯 SUCCESS! Connection updated with fresh schema!")
        print("🔄 Refresh Airbyte UI to see changes")
    else:
        print(f"❌ Update failed: {update_response.text}")

if __name__ == "__main__":
    force_fix_connection()