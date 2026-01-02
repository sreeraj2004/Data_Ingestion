#!/usr/bin/env python3
"""Test custom logging functionality"""

import sys
sys.path.append('/Users/samutha2501/Documents/self1/dags')

from dynamic_airbyte_dag import setup_custom_logging, load_config

def test_logging():
    config = load_config()
    logger = setup_custom_logging(config)
    
    logger.info("Testing INFO level logging")
    logger.warning("Testing WARNING level logging")
    logger.error("Testing ERROR level logging")
    
    print("✅ Check log files in /opt/airflow/logs/pipeline/")

if __name__ == "__main__":
    test_logging()