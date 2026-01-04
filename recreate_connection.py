#!/usr/bin/env python3
"""
Recreate Airbyte connection with correct sync modes - fully automated
"""
import requests
import time

def recreate_connection():
    source_id = "022a84a8-45e9-4603-ae3c-42550e1cbcc2"
    dest_id = "ba165fc2-af04-4cc6-b079-9aed649bd43e"
    old_conn_id = "dbd4633d-ece6-4ec6-8751-bfc611ff5aae"
    
    print("🗑️ Step 1: Deleting old connection...")
    
    # Delete old connection
    delete_response = requests.post(
        "http://localhost:8000/api/v1/connections/delete",
        json={"connectionId": old_conn_id},
        headers={"Content-Type": "application/json"}
    )
    
    if delete_response.status_code == 200:
        print("✅ Old connection deleted")
    else:
        print(f"⚠️ Delete failed: {delete_response.text}")
    
    time.sleep(2)
    
    print("🔄 Step 2: Getting fresh schema...")
    
    # Get fresh schema
    schema_response = requests.post(
        "http://localhost:8000/api/v1/sources/discover_schema",
        json={"sourceId": source_id},
        headers={"Content-Type": "application/json"}
    )
    
    if schema_response.status_code != 200:
        print(f"❌ Schema discovery failed: {schema_response.text}")
        return
    
    catalog = schema_response.json()["catalog"]
    print("✅ Schema discovered")
    
    print("🔧 Step 3: Building sync catalog...")
    
    # Build correct sync catalog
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
    
    print("🆕 Step 4: Creating new connection...")
    
    # Create new connection
    create_payload = {
        "sourceId": source_id,
        "destinationId": dest_id,
        "name": "mysql_sales_to_bronze",
        "namespaceDefinition": "source",
        "status": "active",
        "syncCatalog": {"streams": streams}
    }
    
    create_response = requests.post(
        "http://localhost:8000/api/v1/connections/create",
        json=create_payload,
        headers={"Content-Type": "application/json"}
    )
    
    if create_response.status_code == 200:
        new_conn_id = create_response.json()["connectionId"]
        print(f"🎯 SUCCESS! New connection created: {new_conn_id}")
        print("✅ Sync modes are now properly configured!")
        print("🔄 Refresh Airbyte UI to see the new connection")
    else:
        print(f"❌ Connection creation failed: {create_response.text}")

if __name__ == "__main__":
    recreate_connection()