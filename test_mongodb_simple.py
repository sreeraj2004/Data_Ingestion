#!/usr/bin/env python3
"""
Simple MongoDB Configuration Test
"""
import yaml
import os
import re

def substitute_env_vars(text):
    """Replace ${VAR} and ${VAR:default} with environment variables"""
    def replacer(match):
        var_expr = match.group(1)
        if ':' in var_expr:
            var_name, default = var_expr.split(':', 1)
            return os.getenv(var_name, default)
        return os.getenv(var_expr, '')
    
    return re.sub(r'\$\{([^}]+)\}', replacer, str(text))

def prepare_mongodb_config(source):
    """Test MongoDB config preparation"""
    config = source['config'].copy()
    
    if 'database_config' in config:
        db_config = config['database_config']
        if 'connection_string' in db_config:
            conn_str = db_config['connection_string']
            if 'localhost' in conn_str:
                db_config['connection_string'] = conn_str.replace('localhost', 'host.docker.internal')
    
    return config

def test_mongodb():
    """Test MongoDB configuration"""
    
    # Set test environment variables
    os.environ['MONGODB_USER'] = 'test_user'
    os.environ['MONGODB_PASSWORD'] = 'test_pass'
    os.environ['MONGODB_DATABASE'] = 'events'
    os.environ['MONGODB_AUTH_SOURCE'] = 'admin'
    
    print("🧪 Testing MongoDB Integration...")
    
    try:
        # Load config file
        with open('dags/pipeline-config.yaml', 'r') as f:
            config_text = f.read()
        
        # Substitute environment variables
        config_text = substitute_env_vars(config_text)
        config = yaml.safe_load(config_text)
        
        # Find MongoDB source
        mongodb_source = None
        for source in config['sources']:
            if source['type'] == 'mongodb':
                mongodb_source = source
                break
        
        if not mongodb_source:
            print("❌ MongoDB source not found")
            return False
        
        print(f"✅ Found MongoDB source: {mongodb_source['name']}")
        print(f"   Enabled: {mongodb_source['enabled']}")
        
        # Test config preparation
        prepared_config = prepare_mongodb_config(mongodb_source)
        
        print("\n📋 MongoDB Configuration:")
        db_config = prepared_config['database_config']
        print(f"   Connection String: {db_config['connection_string']}")
        print(f"   Databases: {db_config['databases']}")
        print(f"   Username: {db_config.get('username', 'Not set')}")
        print(f"   Password: {'***' if db_config.get('password') else 'Not set'}")
        print(f"   Auth Source: {db_config.get('auth_source', 'Not set')}")
        
        # Verify configuration
        checks = []
        checks.append(('Host mapping', 'host.docker.internal' in db_config['connection_string']))
        checks.append(('Username set', db_config.get('username') == 'test_user'))
        checks.append(('Password set', db_config.get('password') == 'test_pass'))
        checks.append(('Database set', 'events' in db_config['databases']))
        checks.append(('Auth source set', db_config.get('auth_source') == 'admin'))
        
        print("\n🔍 Configuration Checks:")
        all_passed = True
        for check_name, passed in checks:
            status = "✅" if passed else "❌"
            print(f"   {status} {check_name}")
            if not passed:
                all_passed = False
        
        return all_passed
        
    except Exception as e:
        print(f"❌ Error: {e}")
        return False

if __name__ == "__main__":
    success = test_mongodb()
    print(f"\n{'🎉 MongoDB integration is READY!' if success else '💥 MongoDB integration needs fixes'}")