#!/usr/bin/env python3
"""
Create Missing JSON Connection
"""
import requests
import json

def create_json_connection():
    """Create connection for json_logs source"""
    
    # Source and destination IDs
    json_source_id = "d89e4172-4810-450a-be63-b90075f8e146"
    destination_id = "ba165fc2-af04-4cc6-b079-9aed649bd43e"
    
    print("🔗 Creating JSON connection...")
    
    # Simple connection payload
    payload = {
        "sourceId": json_source_id,
        "destinationId": destination_id,
        "name": "json_logs_to_bronze",
        "namespaceDefinition": "source",
        "status": "active",
        "syncCatalog": {
            "streams": [{
                "stream": {
                    "name": "user_data",
                    "jsonSchema": {"type": "object"},
                    "supportedSyncModes": ["full_refresh"]
                },
                "config": {
                    "syncMode": "full_refresh",
                    "destinationSyncMode": "overwrite", 
                    "selected": True
                }
            }]
        }
    }
    
    try:
        response = requests.post(
            "http://localhost:8000/api/v1/connections/create",
            json=payload,
            headers={"Content-Type": "application/json"}
        )
        
        print(f"Response: {response.status_code}")
        print(f"Content: {response.text}")
        
        if response.status_code == 200:
            data = response.json()
            print(f"✅ Connection created: {data.get('connectionId')}")
            return True
        else:
            print(f"❌ Failed: {response.text}")
            return False
            
    except Exception as e:
        print(f"❌ Error: {e}")
        return False

if __name__ == "__main__":
    success = create_json_connection()
    if success:
        print("\n🎉 JSON connection is now ready!")
        print("   • Go to Airbyte UI: http://localhost:8000")
        print("   • Find json_logs_to_bronze connection")
        print("   • Trigger sync to get JSON data")
    else:
        print("\n💡 Manual steps:")
        print("   1. Go to Airbyte UI: http://localhost:8000")
        print("   2. Click 'Create Connection'")
        print("   3. Select json_logs source")
        print("   4. Select minio_bronze destination")
        print("   5. Configure and save")