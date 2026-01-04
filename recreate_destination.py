#!/usr/bin/env python3

import requests
import json
import os

WORKSPACE_ID = os.getenv('AIRBYTE_WORKSPACE_ID', '9d8c6b20-215f-4c7e-a0fd-b82955e621f4')
BASE_URL = "http://localhost:8000/api/v1"

def recreate_destination():
    """Delete and recreate destination with minimal config"""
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
        
        if bronze_dest:
            print(f"🗑️ Deleting existing minio_bronze destination")
            delete_response = requests.post(f"{BASE_URL}/destinations/delete", 
                                          json={"destinationId": bronze_dest['destinationId']})
            if delete_response.status_code == 204:
                print("✅ Destination deleted successfully")
            else:
                print(f"⚠️ Delete response: {delete_response.status_code}")
        
        # Create new destination with minimal config
        print(f"🔧 Creating new minio_bronze destination with minimal config")
        
        config = {
            "s3_endpoint": "http://host.docker.internal:9000",
            "access_key_id": os.getenv('MINIO_ACCESS_KEY', 'minioadmin'),
            "secret_access_key": os.getenv('MINIO_SECRET_KEY', 'minioadmin'),
            "s3_bucket_name": "bronze",
            "s3_bucket_path": "data",
            "s3_bucket_region": "us-east-1",
            "format": {
                "format_type": "Parquet"
            }
        }
        
        payload = {
            "workspaceId": WORKSPACE_ID,
            "name": "minio_bronze",
            "destinationDefinitionId": "4816b78f-1489-44c1-9060-4b19d5fa9362",
            "connectionConfiguration": config
        }
        
        response = requests.post(f"{BASE_URL}/destinations/create", json=payload)
        if response.status_code == 200:
            dest_id = response.json()["destinationId"]
            print(f"✅ New destination created: {dest_id}")
            print("📁 Using absolute minimal configuration")
            return True
        else:
            print(f"❌ Creation failed: {response.status_code} - {response.text}")
            return False
            
    except Exception as e:
        print(f"Error: {e}")
        return False

if __name__ == "__main__":
    print("🔧 Recreating destination with minimal configuration...")
    print("=" * 60)
    success = recreate_destination()
    if success:
        print("\n🎯 Destination recreated!")
        print("📋 Minimal config should avoid path issues")
        print("🚀 Trigger DAG to recreate connections")
    else:
        print("\n❌ Failed to recreate destination")