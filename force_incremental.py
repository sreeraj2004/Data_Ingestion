#!/usr/bin/env python3
"""
Force incremental sync modes for MySQL tables
"""
import requests

def force_incremental_modes():
    # Get the existing MySQL connection
    conn_id = "8e5528bc-d4a1-411d-9080-3024719d32e9"  # From the logs
    
    # Get current connection
    response = requests.post(
        "http://localhost:8000/api/v1/web_backend/connections/get",
        json={"connectionId": conn_id},
        headers={"Content-Type": "application/json"}
    )
    
    if response.status_code != 200:
        print(f"❌ Failed to get connection: {response.text}")
        return
    
    conn_data = response.json()
    
    # Update sync catalog to force incremental modes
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
            print(f"✅ {stream_name} → incremental (cursor: modified_date)")
            
        elif stream_name == "orders":
            stream["config"] = {
                "syncMode": "incremental",
                "destinationSyncMode": "append_dedup",
                "cursorField": ["updated_at"],
                "primaryKey": [["order_id"]],
                "selected": True
            }
            print(f"✅ {stream_name} → incremental (cursor: updated_at)")
            
        elif stream_name == "products":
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
        print("🎯 SUCCESS! Incremental modes applied!")
        print("🔄 Check Airbyte UI - sync modes should now show correctly")
    else:
        print(f"❌ Update failed: {update_response.text}")

if __name__ == "__main__":
    force_incremental_modes()