#!/usr/bin/env python3

import requests
import json
import os

WORKSPACE_ID = os.getenv('AIRBYTE_WORKSPACE_ID', '9d8c6b20-215f-4c7e-a0fd-b82955e621f4')
BASE_URL = "http://localhost:8000/api/v1"

def fix_path_format():
    """Fix path format to get correct folder structure"""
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
        
        print(f"🔧 Fixing path format for minio_bronze destination")
        
        # Get current destination config
        response = requests.post(f"{BASE_URL}/destinations/get", 
                               json={"destinationId": bronze_dest['destinationId']})
        destination = response.json()
        
        # Fix configuration
        config = destination.get('connectionConfiguration', {})
        
        # Remove s3_bucket_path to avoid double bronze
        config['s3_bucket_path'] = ''
        # Use namespace (connection name) for source organization
        config['s3_path_format'] = '${NAMESPACE}/${YEAR}_${MONTH}_${DAY}/${STREAM_NAME}'
        # Remove file_name_pattern to avoid part numbers
        config.pop('file_name_pattern', None)
        
        print(f"📝 Fixed config:")
        print(f"   - s3_bucket_path: '{config['s3_bucket_path']}'")
        print(f"   - s3_path_format: '{config['s3_path_format']}'")
        print(f"   - file_name_pattern: REMOVED")
        
        # Update destination
        update_payload = {
            "destinationId": bronze_dest['destinationId'],
            "connectionConfiguration": config,
            "name": destination['name'],
            "destinationDefinitionId": destination['destinationDefinitionId']
        }
        
        response = requests.post(f"{BASE_URL}/destinations/update", json=update_payload)
        if response.status_code == 200:
            print("✅ Path format fixed!")
            print("📁 Expected: mysql_sales/2026_01_02/orders.parquet")
            return True
        else:
            print(f"❌ Update failed: {response.status_code} - {response.text}")
            return False
            
    except Exception as e:
        print(f"Error: {e}")
        return False

if __name__ == "__main__":
    print("🔧 Fixing path format to remove double bronze and part numbers...")
    print("=" * 70)
    success = fix_path_format()
    if success:
        print("\n🎯 Path format fixed!")
        print("📋 No more bronze/bronze/ or 0.parquet suffixes")
        print("🚀 Trigger sync to test clean paths")
    else:
        print("\n❌ Failed to fix path format")