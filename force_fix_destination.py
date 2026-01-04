#!/usr/bin/env python3

import requests
import json
import os

WORKSPACE_ID = os.getenv('AIRBYTE_WORKSPACE_ID', '9d8c6b20-215f-4c7e-a0fd-b82955e621f4')
BASE_URL = "http://localhost:8000/api/v1"

def force_fix_destination():
    """Force fix destination configuration"""
    try:
        # Get destinations
        payload = {"workspaceId": WORKSPACE_ID}
        response = requests.post(f"{BASE_URL}/destinations/list", json=payload)
        destinations = response.json().get('destinations', [])
        
        bronze_dest = None
        for dest in destinations:
            if dest.get('name') == 'minio_bronze':
                bronze_dest = dest
                break
        
        if not bronze_dest:
            print("❌ minio_bronze destination not found!")
            return False
        
        print(f"🔧 Force fixing minio_bronze destination configuration")
        
        # Get current destination config
        response = requests.post(f"{BASE_URL}/destinations/get", 
                               json={"destinationId": bronze_dest['destinationId']})
        destination = response.json()
        
        # Completely rebuild configuration
        config = {
            "s3_endpoint": "http://host.docker.internal:9000",
            "access_key_id": os.getenv('MINIO_ACCESS_KEY', 'minioadmin'),
            "secret_access_key": os.getenv('MINIO_SECRET_KEY', 'minioadmin'),
            "s3_bucket_name": "bronze",
            "s3_bucket_path": "",  # Empty to avoid bronze/bronze
            "s3_bucket_region": "us-east-1",
            "format": {
                "format_type": "Parquet",
                "compression": "SNAPPY"
            }
        }
        
        print(f"📝 New clean config:")
        print(f"   - s3_bucket_path: '{config['s3_bucket_path']}'")
        print(f"   - No s3_path_format (use Airbyte defaults)")
        print(f"   - No file_name_pattern (use Airbyte defaults)")
        
        # Update destination
        update_payload = {
            "destinationId": bronze_dest['destinationId'],
            "connectionConfiguration": config,
            "name": destination['name'],
            "destinationDefinitionId": destination['destinationDefinitionId']
        }
        
        response = requests.post(f"{BASE_URL}/destinations/update", json=update_payload)
        if response.status_code == 200:
            print("✅ Destination configuration completely rebuilt!")
            print("📁 Should now use Airbyte default naming")
            return True
        else:
            print(f"❌ Update failed: {response.status_code} - {response.text}")
            return False
            
    except Exception as e:
        print(f"Error: {e}")
        return False

if __name__ == "__main__":
    print("🔧 Force fixing destination configuration...")
    print("=" * 50)
    success = force_fix_destination()
    if success:
        print("\n🎯 Destination rebuilt with clean config!")
        print("📋 Using Airbyte default file naming")
        print("🚀 Trigger sync to test clean structure")
    else:
        print("\n❌ Failed to rebuild destination")