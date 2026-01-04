#!/usr/bin/env python3

import requests
import json
import os

WORKSPACE_ID = os.getenv('AIRBYTE_WORKSPACE_ID', '9d8c6b20-215f-4c7e-a0fd-b82955e621f4')
BASE_URL = "http://localhost:8000/api/v1"

def update_s3_destination_naming():
    """Update S3 destination to use table name in file naming"""
    try:
        # Get destinations
        payload = {"workspaceId": WORKSPACE_ID}
        response = requests.post(f"{BASE_URL}/destinations/list", json=payload)
        destinations = response.json().get('destinations', [])
        
        s3_dest = None
        for dest in destinations:
            if 's3' in dest.get('name', '').lower() or 'minio' in dest.get('name', '').lower():
                s3_dest = dest
                break
        
        if not s3_dest:
            print("❌ No S3/MinIO destination found!")
            return False
        
        print(f"🔧 Updating S3 destination: {s3_dest['name']}")
        
        # Get current destination config
        response = requests.post(f"{BASE_URL}/destinations/get", 
                               json={"destinationId": s3_dest['destinationId']})
        destination = response.json()
        
        # Update configuration to include table name in file naming
        config = destination.get('connectionConfiguration', {})
        
        # Set file naming pattern to include stream (table) name
        config['file_name_pattern'] = '{stream_name}.parquet'
        config['s3_bucket_path'] = 'bronze'  # Base path
        
        print(f"📝 New file naming pattern: {config['file_name_pattern']}")
        
        # Update destination
        update_payload = {
            "destinationId": s3_dest['destinationId'],
            "connectionConfiguration": config,
            "name": destination['name'],
            "destinationDefinitionId": destination['destinationDefinitionId']
        }
        
        response = requests.post(f"{BASE_URL}/destinations/update", json=update_payload)
        if response.status_code == 200:
            print("✅ S3 destination updated successfully!")
            print("📁 Files will now be named: orders.parquet, customers.parquet, products.parquet")
            return True
        else:
            print(f"❌ Update failed: {response.status_code} - {response.text}")
            return False
            
    except Exception as e:
        print(f"Error: {e}")
        return False

if __name__ == "__main__":
    print("🔧 Updating S3 destination file naming to include table names...")
    print("=" * 60)
    success = update_s3_destination_naming()
    if success:
        print("\n🎯 File naming updated!")
        print("📋 Pattern: {stream_name}.parquet")
        print("📁 Examples: orders.parquet, customers.parquet, products.parquet")
    else:
        print("\n❌ Failed to update file naming")