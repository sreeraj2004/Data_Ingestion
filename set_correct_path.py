#!/usr/bin/env python3

import requests
import json
import os
from datetime import datetime

WORKSPACE_ID = os.getenv('AIRBYTE_WORKSPACE_ID', '9d8c6b20-215f-4c7e-a0fd-b82955e621f4')
BASE_URL = "http://localhost:8000/api/v1"

def set_correct_path_format():
    """Set S3 path format to bronze/{source_type}/{date}/{file_name}.parquet"""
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
        
        print(f"🔧 Setting correct path format for: {s3_dest['name']}")
        
        # Get current destination config
        response = requests.post(f"{BASE_URL}/destinations/get", 
                               json={"destinationId": s3_dest['destinationId']})
        destination = response.json()
        
        # Set the correct path format
        config = destination.get('connectionConfiguration', {})
        
        # Use Airbyte variables for proper path structure
        config['s3_path_format'] = 'mysql/${YEAR}_${MONTH}_${DAY}/${STREAM_NAME}'
        config['s3_bucket_path'] = ''
        config['file_name_pattern'] = '{part_number}.parquet'
        
        print(f"📝 New path format:")
        print(f"   - s3_path_format: '{config['s3_path_format']}'")
        print(f"   - file_name_pattern: '{config['file_name_pattern']}'")
        print(f"   - Expected: bronze/mysql/2026_01_02/orders.parquet")
        
        # Update destination
        update_payload = {
            "destinationId": s3_dest['destinationId'],
            "connectionConfiguration": config,
            "name": destination['name'],
            "destinationDefinitionId": destination['destinationDefinitionId']
        }
        
        response = requests.post(f"{BASE_URL}/destinations/update", json=update_payload)
        if response.status_code == 200:
            print("✅ Path format updated successfully!")
            print("📁 Structure: bronze/mysql/2026_01_02/orders.parquet")
            return True
        else:
            print(f"❌ Update failed: {response.status_code} - {response.text}")
            return False
            
    except Exception as e:
        print(f"Error: {e}")
        return False

if __name__ == "__main__":
    print("🔧 Setting correct S3 path format: bronze/{source_type}/{date}/{file_name}.parquet")
    print("=" * 70)
    success = set_correct_path_format()
    if success:
        print("\n🎯 Path format configured correctly!")
        print("📋 Format: bronze/mysql/2026_01_02/orders.parquet")
        print("🚀 Trigger sync to test the new structure")
    else:
        print("\n❌ Failed to set path format")