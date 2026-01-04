#!/usr/bin/env python3
import requests

def manual_ui_fix():
    # Direct UI API call to set sync modes
    payload = {
        "connectionId": "dbd4633d-ece6-4ec6-8751-bfc611ff5aae",
        "syncCatalog": {
            "streams": [
                {
                    "stream": {
                        "name": "customers",
                        "namespace": "sales"
                    },
                    "config": {
                        "syncMode": "incremental",
                        "destinationSyncMode": "append_dedup",
                        "cursorField": ["modified_date"],
                        "primaryKey": [["customer_id"]],
                        "selected": True
                    }
                },
                {
                    "stream": {
                        "name": "orders", 
                        "namespace": "sales"
                    },
                    "config": {
                        "syncMode": "incremental",
                        "destinationSyncMode": "append_dedup", 
                        "cursorField": ["updated_at"],
                        "primaryKey": [["order_id"]],
                        "selected": True
                    }
                },
                {
                    "stream": {
                        "name": "products",
                        "namespace": "sales"
                    },
                    "config": {
                        "syncMode": "full_refresh",
                        "destinationSyncMode": "overwrite",
                        "selected": True
                    }
                }
            ]
        }
    }
    
    # Try multiple API endpoints
    endpoints = [
        "http://localhost:8000/api/v1/web_backend/connections/update",
        "http://localhost:8000/api/v1/connections/update"
    ]
    
    for endpoint in endpoints:
        print(f"🔄 Trying {endpoint}...")
        response = requests.post(endpoint, json=payload, headers={"Content-Type": "application/json"})
        
        if response.status_code == 200:
            print(f"✅ SUCCESS via {endpoint}")
            return
        else:
            print(f"❌ Failed: {response.status_code} - {response.text[:100]}")
    
    print("❌ All endpoints failed")

if __name__ == "__main__":
    manual_ui_fix()