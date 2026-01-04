#!/usr/bin/env python3
"""
Direct fix for Airbyte sync modes UI issue
"""
import requests
import json

def fix_sync_modes():
    # Get current connection
    conn_id = "dbd4633d-ece6-4ec6-8751-bfc611ff5aae"
    
    # Get connection details
    response = requests.post(
        "http://localhost:8000/api/v1/web_backend/connections/get",
        json={"connectionId": conn_id},
        headers={"Content-Type": "application/json"}
    )
    
    if response.status_code != 200:
        print(f"Failed to get connection: {response.text}")
        return
    
    conn_data = response.json()
    print("✅ Got connection data")
    
    # Update sync catalog with correct modes
    for stream in conn_data["syncCatalog"]["streams"]:
        stream_name = stream["stream"]["name"]
        
        if stream_name == "customers":
            stream["config"] = {
                "syncMode": "incremental",
                "destinationSyncMode": "append_dedup", 
                "cursorField": ["modified_date"],
                "primaryKey": [["customer_id"]],
                "selected": True
            }
            print(f"✅ Updated {stream_name} to incremental")
            
        elif stream_name == "orders":
            stream["config"] = {
                "syncMode": "incremental",
                "destinationSyncMode": "append_dedup",
                "cursorField": ["updated_at"], 
                "primaryKey": [["order_id"]],
                "selected": True
            }
            print(f"✅ Updated {stream_name} to incremental")
            
        elif stream_name == "products":
            stream["config"] = {
                "syncMode": "full_refresh",
                "destinationSyncMode": "overwrite",
                "selected": True
            }
            print(f"✅ Updated {stream_name} to full_refresh")
    
    # Update connection
    update_response = requests.post(
        "http://localhost:8000/api/v1/web_backend/connections/update",
        json=conn_data,
        headers={"Content-Type": "application/json"}
    )
    
    if update_response.status_code == 200:
        print("🎯 Connection updated successfully!")
        print("🔄 Refresh the Airbyte UI to see changes")
    else:
        print(f"❌ Update failed: {update_response.text}")

if __name__ == "__main__":
    fix_sync_modes()