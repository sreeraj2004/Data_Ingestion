#!/usr/bin/env python3

import requests
import json
import os

WORKSPACE_ID = os.getenv('AIRBYTE_WORKSPACE_ID', '9d8c6b20-215f-4c7e-a0fd-b82955e621f4')
BASE_URL = "http://localhost:8000/api/v1"

def force_clean_file_names():
    """Force clean file names by using custom path format"""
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
        
        print(f"🔧 Forcing clean file names for: {s3_dest['name']}")
        
        # Get current destination config
        response = requests.post(f"{BASE_URL}/destinations/get", 
                               json={"destinationId": s3_dest['destinationId']})
        destination = response.json()
        
        # Force clean naming by using a custom format
        config = destination.get('connectionConfiguration', {})
        
        # Use a path format that puts stream name as filename directly
        config['s3_path_format'] = '${STREAM_NAME}.parquet'
        config['s3_bucket_path'] = ''
        # Remove file_name_pattern to prevent additional naming
        config.pop('file_name_pattern', None)
        
        print(f"📝 Forced config:")
        print(f"   - s3_path_format: '{config['s3_path_format']}'")
        print(f"   - s3_bucket_path: '{config['s3_bucket_path']}'")
        print(f"   - file_name_pattern: REMOVED")
        
        # Update destination
        update_payload = {
            "destinationId": s3_dest['destinationId'],
            "connectionConfiguration": config,
            "name": destination['name'],
            "destinationDefinitionId": destination['destinationDefinitionId']
        }
        
        response = requests.post(f"{BASE_URL}/destinations/update", json=update_payload)
        if response.status_code == 200:
            print("✅ Destination updated with forced clean naming!")
            print("📁 Files should be: orders.parquet, customers.parquet, products.parquet")
            return True
        else:
            print(f"❌ Update failed: {response.status_code} - {response.text}")
            return False
            
    except Exception as e:
        print(f"Error: {e}")
        return False

if __name__ == "__main__":
    print("🔧 Forcing clean file names by overriding Airbyte defaults...")
    print("=" * 60)
    success = force_clean_file_names()
    if success:
        print("\n🎯 Clean naming forced!")
        print("📋 Path format: ${STREAM_NAME}.parquet")
        print("🚀 This should finally give clean table names!")
    else:
        print("\n❌ Failed to force clean naming")