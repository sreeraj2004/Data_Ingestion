#!/usr/bin/env python3
"""Test schema evolution functionality"""

import sys
sys.path.append('/Users/samutha2501/Documents/self1/dags')

from dynamic_airbyte_dag import track_schema_changes, load_config

def test_schema_evolution():
    config = load_config()
    
    # Mock old schema
    old_schema = {
        "streams": [{
            "json_schema": {
                "properties": {
                    "id": {"type": "integer"},
                    "name": {"type": "string"},
                    "email": {"type": "string"}
                }
            }
        }]
    }
    
    # Mock new schema (added phone, removed email)
    new_schema = {
        "streams": [{
            "json_schema": {
                "properties": {
                    "id": {"type": "integer"},
                    "name": {"type": "string"},
                    "phone": {"type": "string"}
                }
            }
        }]
    }
    
    changes = track_schema_changes("test_source", old_schema, new_schema, config)
    print(f"✅ Schema changes detected: {len(changes)}")
    print("📁 Check /opt/airflow/logs/schema_diffs/ for diff files")

if __name__ == "__main__":
    test_schema_evolution()