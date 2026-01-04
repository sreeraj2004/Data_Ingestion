#!/usr/bin/env python3

import requests
import json
import os

WORKSPACE_ID = os.getenv('AIRBYTE_WORKSPACE_ID', '9d8c6b20-215f-4c7e-a0fd-b82955e621f4')
BASE_URL = "http://localhost:8000/api/v1"

def remove_part_number():
    """Remove part number from file names to get clean table names"""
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
        
        print(f"🔧 Removing part number from file names: {s3_dest['name']}")
        
        # Get current destination config
        response = requests.post(f"{BASE_URL}/destinations/get", 
                               json={"destinationId": s3_dest['destinationId']})
        destination = response.json()
        
        # Update configuration to remove part number
        config = destination.get('connectionConfiguration', {})
        
        # Change file_name_pattern to just .parquet (no part number)
        config['s3_path_format'] = 'mysql/${YEAR}_${MONTH}_${DAY}/${STREAM_NAME}.parquet'
        config.pop('file_name_pattern', None)  # Remove file_name_pattern completely
        
        print(f"📝 Updated config:")
        print(f"   - s3_path_format: '{config['s3_path_format']}'")
        print(f"   - file_name_pattern: REMOVED")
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
            print("✅ File naming updated successfully!")
            print("📁 Files: orders.parquet, customers.parquet, products.parquet")
            return True
        else:
            print(f"❌ Update failed: {response.status_code} - {response.text}")
            return False
            
    except Exception as e:
        print(f"Error: {e}")
        return False

if __name__ == "__main__":
    print("🔧 Removing part numbers from file names...")
    print("=" * 50)
    success = remove_part_number()
    if success:
        print("\n🎯 Clean file names configured!")
        print("📋 No more '0' at the end of file names")
        print("🚀 Trigger sync to test clean names")
    else:
        print("\n❌ Failed to remove part numbers")