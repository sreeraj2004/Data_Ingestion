#!/usr/bin/env python3

import requests
import json
import os

WORKSPACE_ID = os.getenv('AIRBYTE_WORKSPACE_ID', '9d8c6b20-215f-4c7e-a0fd-b82955e621f4')
BASE_URL = "http://localhost:8000/api/v1"

def fix_s3_path_format():
    """Set S3 Path Format to prevent timestamp prefixes"""
    try:
        # Get destinations
        payload = {"workspaceId": WORKSPACE_ID}
        response = requests.post(f"{BASE_URL}/destinations/list", json=payload)
        destinations = response.json().get('destinations', [])
        
        s3_dest = None
        for dest in destinations:
            if 'minio' in dest.get('name', '').lower():
                s3_dest = dest
                break
        
        if not s3_dest:
            print("❌ No MinIO destination found!")
            return False
        
        print(f"🔧 Fixing S3 destination: {s3_dest['name']}")
        
        # Get current destination config
        response = requests.post(f"{BASE_URL}/destinations/get", 
                               json={"destinationId": s3_dest['destinationId']})
        destination = response.json()
        
        # Update configuration with custom S3 Path Format
        config = destination.get('connectionConfiguration', {})
        
        # Set S3 Path Format to just use stream name (prevents timestamps)
        config['s3_path_format'] = '${STREAM_NAME}'
        config['s3_bucket_path'] = ''  # Empty to avoid extra folders
        config['file_name_pattern'] = '{part_number}'  # Simple part numbering
        
        print(f"📝 Updated config:")
        print(f"   - s3_path_format: '{config['s3_path_format']}'")
        print(f"   - s3_bucket_path: '{config['s3_bucket_path']}'")
        print(f"   - file_name_pattern: '{config['file_name_pattern']}'")
        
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
            print("📁 Files should now be: orders.parquet, customers.parquet, products.parquet")
            return True
        else:
            print(f"❌ Update failed: {response.status_code} - {response.text}")
            return False
            
    except Exception as e:
        print(f"Error: {e}")
        return False

if __name__ == "__main__":
    print("🔧 Setting S3 Path Format to prevent timestamp prefixes...")
    print("=" * 60)
    success = fix_s3_path_format()
    if success:
        print("\n🎯 S3 Path Format configured!")
        print("📋 Expected: orders.parquet, customers.parquet, products.parquet")
        print("🚀 Trigger a new sync to test clean file names")
    else:
        print("\n❌ Failed to update S3 Path Format")