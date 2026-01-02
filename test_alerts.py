#!/usr/bin/env python3
"""Test alerting functionality"""

import sys
sys.path.append('/Users/samutha2501/Documents/self1/dags')

from dynamic_airbyte_dag import send_alerts, load_config

def test_alerts():
    config = load_config()
    
    # Test different alert types
    send_alerts("Test failure alert", config, 'failure')
    send_alerts("Test schema change alert", config, 'schema_change')
    send_alerts("Test info alert", config, 'info')
    
    print("✅ Alerts sent - check console output")

if __name__ == "__main__":
    test_alerts()