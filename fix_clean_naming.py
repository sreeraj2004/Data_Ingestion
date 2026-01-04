#!/usr/bin/env python3

import requests
import json
import os

WORKSPACE_ID = os.getenv('AIRBYTE_WORKSPACE_ID', '9d8c6b20-215f-4c7e-a0fd-b82955e621f4')
BASE_URL = "http://localhost:8000/api/v1"

def fix_s3_file_naming():
    """Fix S3 destination to get clean table names without timestamps"""
    try:
        # Get destinations
        payload = {"workspaceId": WORKSPACE_ID}
        response = requests.post(f"{BASE_URL}/destinations/list", json=payload)
        destinations = response.json().get('destinations', [])
        
        s3_dest = None
        for dest in destinations:
            if 'minio' in dest.get('name', '').lower() or 's3' in dest.get('name', '').lower():
                s3_dest = dest
                break
        
        if not s3_dest:
            print("❌ No S3/MinIO destination found!")
            return False
        
        print(f"🔧 Fixing S3 destination: {s3_dest['name']}")
        
        # Get current destination config
        response = requests.post(f"{BASE_URL}/destinations/get", 
                               json={"destinationId": s3_dest['destinationId']})
        destination = response.json()
        
        # Update configuration to remove timestamp prefixes
        config = destination.get('connectionConfiguration', {})
        
        # Clear S3 path format to prevent timestamp prefixes
        config.pop('s3_path_format', None)
        config['s3_bucket_path'] = ''  # Empty path to avoid extra folders
        config['file_name_pattern'] = '{stream_name}'  # Remove .parquet extension, let Airbyte add it
        
        # Ensure format settings
        config['format_type'] = 'Parquet'
        config['compression'] = 'SNAPPY'
        
        print(f"📝 Updated config:")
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
    print("🔧 Fixing S3 file naming to remove timestamp prefixes...")
    print("=" * 60)
    success = fix_s3_file_naming()
    if success:
        print("\n🎯 Configuration updated!")
        print("📋 Expected files: orders.parquet, customers.parquet, products.parquet")
        print("🚀 Trigger a new sync to test the clean file names")
    else:
        print("\n❌ Failed to update configuration")