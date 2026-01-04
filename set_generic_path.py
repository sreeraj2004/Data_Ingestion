#!/usr/bin/env python3

import requests
import json
import os

WORKSPACE_ID = os.getenv('AIRBYTE_WORKSPACE_ID', '9d8c6b20-215f-4c7e-a0fd-b82955e621f4')
BASE_URL = "http://localhost:8000/api/v1"

def set_generic_path_format():
    """Set generic path format that works for all source types"""
    try:
        # Get destinations
        payload = {"workspaceId": WORKSPACE_ID}
        response = requests.post(f"{BASE_URL}/destinations/list", json=payload)
        destinations = response.json().get('destinations', [])
        
        # Find minio_bronze destination
        bronze_dest = None
        for dest in destinations:
            if dest.get('name') == 'minio_bronze':
                bronze_dest = dest
                break
        
        if not bronze_dest:
            print("❌ minio_bronze destination not found!")
            return False
        
        print(f"🔧 Updating minio_bronze destination with generic path format")
        
        # Get current destination config
        response = requests.post(f"{BASE_URL}/destinations/get", 
                               json={"destinationId": bronze_dest['destinationId']})
        destination = response.json()
        
        # Update configuration with generic path format
        config = destination.get('connectionConfiguration', {})
        
        # Use namespace (source name) to organize by source type
        config['s3_path_format'] = '${NAMESPACE}/${YEAR}_${MONTH}_${DAY}/${STREAM_NAME}.parquet'
        config['s3_bucket_path'] = ''
        
        print(f"📝 New path format: {config['s3_path_format']}")
        print(f"📁 Expected: mysql_sales/2026_01_02/orders.parquet")
        
        # Update destination
        update_payload = {
            "destinationId": bronze_dest['destinationId'],
            "connectionConfiguration": config,
            "name": destination['name'],
            "destinationDefinitionId": destination['destinationDefinitionId']
        }
        
        response = requests.post(f"{BASE_URL}/destinations/update", json=update_payload)
        if response.status_code == 200:
            print("✅ Destination updated with generic path format!")
            return True
        else:
            print(f"❌ Update failed: {response.status_code} - {response.text}")
            return False
            
    except Exception as e:
        print(f"Error: {e}")
        return False

if __name__ == "__main__":
    print("🔧 Setting generic path format for single destination...")
    print("=" * 60)
    success = set_generic_path_format()
    if success:
        print("\n🎯 Single destination with dynamic paths!")
        print("📋 Uses source name as folder: mysql_sales/2026_01_02/orders.parquet")
        print("🚀 All sources use same destination, different paths")
    else:
        print("\n❌ Failed to set generic path format")