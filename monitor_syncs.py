#!/usr/bin/env python3

import requests
import json
import time
import os

WORKSPACE_ID = os.getenv('AIRBYTE_WORKSPACE_ID', '9d8c6b20-215f-4c7e-a0fd-b82955e621f4')
BASE_URL = "http://localhost:8000/api/v1"

def get_recent_jobs():
    """Get recent sync jobs"""
    try:
        payload = {"configTypes": ["sync"], "configId": ""}
        response = requests.post(f"{BASE_URL}/jobs/list", json=payload)
        if response.status_code == 200:
            jobs = response.json().get('jobs', [])
            return sorted(jobs, key=lambda x: x.get('createdAt', 0), reverse=True)[:5]
        return []
    except Exception as e:
        print(f"Error getting jobs: {e}")
        return []

def get_job_info(job_id):
    """Get detailed job information"""
    try:
        response = requests.post(f"{BASE_URL}/jobs/get", json={"id": job_id})
        if response.status_code == 200:
            return response.json()
        return None
    except Exception as e:
        print(f"Error getting job info: {e}")
        return None

def monitor_syncs():
    """Monitor recent sync jobs"""
    print("🔍 Monitoring Airbyte sync jobs...")
    print("=" * 60)
    
    jobs = get_recent_jobs()
    if not jobs:
        print("No recent jobs found")
        return
    
    for job in jobs:
        job_id = job.get('job', {}).get('id')
        status = job.get('job', {}).get('status', 'unknown')
        created_at = job.get('job', {}).get('createdAt', 0)
        
        print(f"\n📋 Job ID: {job_id}")
        print(f"   Status: {status}")
        print(f"   Created: {time.strftime('%Y-%m-%d %H:%M:%S', time.localtime(created_at/1000))}")
        
        # Get detailed job info
        job_info = get_job_info(job_id)
        if job_info:
            attempts = job_info.get('attempts', [])
            if attempts:
                latest_attempt = attempts[-1]
                records_synced = latest_attempt.get('recordsSynced', 0)
                bytes_synced = latest_attempt.get('totalStats', {}).get('bytesEmitted', 0)
                
                print(f"   Records Synced: {records_synced:,}")
                print(f"   Bytes Synced: {bytes_synced:,}")
                
                # Check for stream stats
                stream_stats = latest_attempt.get('streamStats', [])
                if stream_stats:
                    print(f"   📊 Stream Details:")
                    for stream in stream_stats:
                        stream_name = stream.get('streamName', 'unknown')
                        records = stream.get('stats', {}).get('recordsEmitted', 0)
                        bytes_emitted = stream.get('stats', {}).get('bytesEmitted', 0)
                        print(f"      • {stream_name}: {records:,} records, {bytes_emitted:,} bytes")
        
        print("-" * 40)

if __name__ == "__main__":
    monitor_syncs()
    
    print("\n🔄 Watching for new sync activity (press Ctrl+C to stop)...")
    try:
        while True:
            time.sleep(10)
            print(f"\n⏰ {time.strftime('%H:%M:%S')} - Checking for updates...")
            monitor_syncs()
    except KeyboardInterrupt:
        print("\n👋 Monitoring stopped.")