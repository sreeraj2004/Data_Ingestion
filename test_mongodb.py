#!/usr/bin/env python3
"""
Test MongoDB Integration
"""
import os
import sys
sys.path.append('/Users/samutha2501/Documents/self1/dags')

from dynamic_airbyte_dag import load_config, prepare_source_config

def test_mongodb_config():
    """Test MongoDB configuration parsing"""
    
    # Set test environment variables
    os.environ['MONGODB_USER'] = 'test_user'
    os.environ['MONGODB_PASSWORD'] = 'test_pass'
    os.environ['MONGODB_DATABASE'] = 'events'
    os.environ['MONGODB_AUTH_SOURCE'] = 'admin'
    
    try:
        # Load config
        config = load_config()
        
        # Find MongoDB source
        mongodb_source = None
        for source in config['sources']:
            if source['type'] == 'mongodb':
                mongodb_source = source
                break
        
        if not mongodb_source:
            print("❌ MongoDB source not found in config")
            return False
        
        print(f"✅ Found MongoDB source: {mongodb_source['name']}")
        print(f"   Enabled: {mongodb_source['enabled']}")
        
        # Test config preparation
        prepared_config = prepare_source_config(mongodb_source)
        
        print("\n📋 Prepared MongoDB Config:")
        print(f"   Connection String: {prepared_config['database_config']['connection_string']}")
        print(f"   Databases: {prepared_config['database_config']['databases']}")
        print(f"   Username: {prepared_config['database_config'].get('username', 'Not set')}")
        print(f"   Auth Source: {prepared_config['database_config'].get('auth_source', 'Not set')}")
        
        # Verify host mapping
        if 'host.docker.internal' in prepared_config['database_config']['connection_string']:
            print("✅ Host correctly mapped to docker internal")
        else:
            print("⚠️  Host not mapped to docker internal")
        
        return True
        
    except Exception as e:
        print(f"❌ Error testing MongoDB config: {e}")
        return False

if __name__ == "__main__":
    print("🧪 Testing MongoDB Integration...")
    success = test_mongodb_config()
    print(f"\n{'✅ MongoDB integration test PASSED' if success else '❌ MongoDB integration test FAILED'}")