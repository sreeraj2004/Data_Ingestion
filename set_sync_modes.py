#!/usr/bin/env python3
"""
Set sync modes exactly as requested:
- customers: incremental
- orders: incremental  
- products: full_refresh
"""
import requests

def set_correct_sync_modes():
    conn_id = "dbd4633d-ece6-4ec6-8751-bfc611ff5aae"
    
    # Get connection
    response = requests.post(
        "http://localhost:8000/api/v1/web_backend/connections/get",
        json={"connectionId": conn_id},
        headers={"Content-Type": "application/json"}
    )
    
    if response.status_code != 200:
        print(f"❌ Failed to get connection: {response.text}")
        return
    
    conn_data = response.json()
    
    # Set sync modes exactly as requested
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
            print("✅ customers → incremental (cursor: modified_date)")
            
        elif stream_name == "orders":
            stream["config"] = {
                "syncMode": "incremental", 
                "destinationSyncMode": "append_dedup",
                "cursorField": ["updated_at"],
                "primaryKey": [["order_id"]],
                "selected": True
            }
            print("✅ orders → incremental (cursor: updated_at)")
            
        elif stream_name == "products":
            stream["config"] = {
                "syncMode": "full_refresh",
                "destinationSyncMode": "overwrite", 
                "selected": True
            }
            print("✅ products → full_refresh")
    
    # Update connection
    update_response = requests.post(
        "http://localhost:8000/api/v1/web_backend/connections/update",
        json=conn_data,
        headers={"Content-Type": "application/json"}
    )
    
    if update_response.status_code == 200:
        print("🎯 SUCCESS! All sync modes set correctly!")
        print("🔄 Refresh Airbyte UI now")
    else:
        print(f"❌ Update failed: {update_response.text}")

if __name__ == "__main__":
    set_correct_sync_modes()