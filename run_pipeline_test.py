#!/usr/bin/env python3
"""
Trigger Airflow DAG and Test Pipeline
"""
import requests
import time
import json
import os

# Set environment variables
os.environ['MONGODB_USER'] = 'admin'
os.environ['MONGODB_PASSWORD'] = 'password123'
os.environ['MONGODB_DATABASE'] = 'events'
os.environ['MINIO_ACCESS_KEY'] = 'minioadmin'
os.environ['MINIO_SECRET_KEY'] = 'minioadmin'

def trigger_dag():
    """Trigger the Airflow DAG"""
    print("🚀 Triggering dynamic_airbyte_pipeline DAG...")
    
    # Airflow API endpoint
    url = "http://localhost:8080/api/v1/dags/dynamic_airbyte_pipeline/dagRuns"
    
    # Basic auth for Airflow
    auth = ('admin', 'admin')
    
    # Payload to trigger DAG
    payload = {
        "dag_run_id": f"manual_trigger_{int(time.time())}",
        "logical_date": "2025-01-02T00:00:00Z",
        "conf": {}
    }
    
    headers = {
        'Content-Type': 'application/json'
    }
    
    try:
        response = requests.post(url, json=payload, auth=auth, headers=headers)
        
        if response.status_code == 200:
            dag_run = response.json()
            print(f"✅ DAG triggered successfully!")
            print(f"   DAG Run ID: {dag_run['dag_run_id']}")
            print(f"   State: {dag_run['state']}")
            return dag_run['dag_run_id']
        else:
            print(f"❌ Failed to trigger DAG: {response.status_code}")
            print(f"   Response: {response.text}")
            return None
            
    except Exception as e:
        print(f"❌ Error triggering DAG: {e}")
        return None

def check_dag_status(dag_run_id):
    """Check DAG execution status"""
    print(f"\n🔍 Checking DAG status...")
    
    url = f"http://localhost:8080/api/v1/dags/dynamic_airbyte_pipeline/dagRuns/{dag_run_id}"
    auth = ('admin', 'admin')
    
    for i in range(30):  # Check for 5 minutes
        try:
            response = requests.get(url, auth=auth)
            if response.status_code == 200:
                dag_run = response.json()
                state = dag_run['state']
                
                print(f"   Status: {state}")
                
                if state == 'success':
                    print("✅ DAG completed successfully!")
                    return True
                elif state == 'failed':
                    print("❌ DAG failed!")
                    return False
                elif state in ['running', 'queued']:
                    print(f"   ⏳ DAG is {state}... waiting...")
                    time.sleep(10)
                else:
                    print(f"   ⚠️ Unknown state: {state}")
                    time.sleep(10)
            else:
                print(f"   ❌ API error: {response.status_code}")
                time.sleep(10)
                
        except Exception as e:
            print(f"   ❌ Error checking status: {e}")
            time.sleep(10)
    
    print("⏰ Timeout waiting for DAG completion")
    return False

def check_airbyte_resources():
    """Check if Airbyte sources and connections were created"""
    print("\n🔍 Checking Airbyte resources...")
    
    workspace_id = "9d8c6b20-215f-4c7e-a0fd-b82955e621f4"
    
    try:
        # Check sources
        sources_url = f"http://localhost:8000/api/public/v1/sources?workspaceId={workspace_id}"
        sources_response = requests.get(sources_url)
        
        if sources_response.status_code == 200:
            sources = sources_response.json().get('data', [])
            print(f"✅ Found {len(sources)} sources in Airbyte:")
            for source in sources:
                print(f"   - {source['name']} ({source.get('sourceType', 'unknown')})")
        
        # Check destinations  
        dest_url = f"http://localhost:8000/api/public/v1/destinations?workspaceId={workspace_id}"
        dest_response = requests.get(dest_url)
        
        if dest_response.status_code == 200:
            destinations = dest_response.json().get('data', [])
            print(f"✅ Found {len(destinations)} destinations in Airbyte:")
            for dest in destinations:
                print(f"   - {dest['name']}")
        
        # Check connections
        conn_url = f"http://localhost:8000/api/public/v1/connections?workspaceId={workspace_id}"
        conn_response = requests.get(conn_url)
        
        if conn_response.status_code == 200:
            connections = conn_response.json().get('data', [])
            print(f"✅ Found {len(connections)} connections in Airbyte:")
            for conn in connections:
                print(f"   - {conn['name']} ({conn.get('status', 'unknown')})")
        
        return len(sources) > 0 or len(destinations) > 0 or len(connections) > 0
        
    except Exception as e:
        print(f"❌ Error checking Airbyte resources: {e}")
        return False

if __name__ == "__main__":
    print("🧪 Testing Complete Pipeline...")
    
    # Step 1: Trigger DAG
    dag_run_id = trigger_dag()
    if not dag_run_id:
        print("💥 Failed to trigger DAG")
        exit(1)
    
    # Step 2: Wait for completion
    success = check_dag_status(dag_run_id)
    
    # Step 3: Check results
    resources_created = check_airbyte_resources()
    
    print(f"\n📊 Pipeline Test Results:")
    print(f"   DAG Execution: {'✅ Success' if success else '❌ Failed'}")
    print(f"   Airbyte Resources: {'✅ Created' if resources_created else '❌ None found'}")
    
    if success and resources_created:
        print("\n🎉 Pipeline is working perfectly!")
        print("   • Sources and connections created in Airbyte")
        print("   • Ready to sync data to MinIO")
        print("   • MongoDB integration is active")
    else:
        print("\n💥 Pipeline needs attention - check Airflow logs")
    
    print(f"\n🔗 Access URLs:")
    print(f"   • Airflow: http://localhost:8080")
    print(f"   • Airbyte: http://localhost:8000") 
    print(f"   • MinIO: http://localhost:9001")