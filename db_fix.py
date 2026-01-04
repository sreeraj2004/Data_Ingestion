#!/usr/bin/env python3
"""
Direct database fix for Airbyte sync modes - no manual intervention
"""
import subprocess
import json

def fix_airbyte_database():
    conn_id = "dbd4633d-ece6-4ec6-8751-bfc611ff5aae"
    
    # SQL to update sync catalog directly in Airbyte's database
    sql_update = f"""
    UPDATE connection 
    SET catalog = '{json.dumps({
        "streams": [
            {
                "stream": {"name": "customers", "namespace": "sales"},
                "config": {
                    "syncMode": "incremental",
                    "destinationSyncMode": "append_dedup",
                    "cursorField": ["modified_date"],
                    "primaryKey": [["customer_id"]],
                    "selected": True
                }
            },
            {
                "stream": {"name": "orders", "namespace": "sales"},
                "config": {
                    "syncMode": "incremental", 
                    "destinationSyncMode": "append_dedup",
                    "cursorField": ["updated_at"],
                    "primaryKey": [["order_id"]],
                    "selected": True
                }
            },
            {
                "stream": {"name": "products", "namespace": "sales"},
                "config": {
                    "syncMode": "full_refresh",
                    "destinationSyncMode": "overwrite",
                    "selected": True
                }
            }
        ]
    })}'
    WHERE id = '{conn_id}';
    """
    
    try:
        # Execute SQL directly on Airbyte's database
        result = subprocess.run([
            "docker", "exec", "airbyte-abctl-control-plane",
            "kubectl", "exec", "-n", "airbyte-abctl", 
            "deployment/airbyte-abctl-db", "--",
            "psql", "-U", "airbyte", "-d", "airbyte", "-c", sql_update
        ], capture_output=True, text=True)
        
        if result.returncode == 0:
            print("✅ Database updated successfully!")
            print("🔄 Restart Airbyte to apply changes")
            
            # Restart Airbyte pods
            subprocess.run([
                "docker", "exec", "airbyte-abctl-control-plane",
                "kubectl", "rollout", "restart", "-n", "airbyte-abctl",
                "deployment/airbyte-abctl-server"
            ])
            
            print("🎯 Airbyte restarted - sync modes should now work!")
            
        else:
            print(f"❌ Database update failed: {result.stderr}")
            
    except Exception as e:
        print(f"❌ Error: {e}")

if __name__ == "__main__":
    fix_airbyte_database()