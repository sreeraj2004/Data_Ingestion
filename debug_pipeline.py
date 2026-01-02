#!/usr/bin/env python3
"""
Debug Airflow DAG and Airbyte Connection
"""
import sys
import os
sys.path.append('/Users/samutha2501/Documents/self1/dags')

# Set environment variables
os.environ['MONGODB_USER'] = 'admin'
os.environ['MONGODB_PASSWORD'] = 'password123'
os.environ['MONGODB_DATABASE'] = 'events'
os.environ['MINIO_ACCESS_KEY'] = 'minioadmin'
os.environ['MINIO_SECRET_KEY'] = 'minioadmin'

def test_airbyte_connection():
    """Test basic Airbyte connection"""
    try:
        from airbyte_client import AirbyteClient
        
        print("🔍 Testing Airbyte connection...")
        client = AirbyteClient()
        
        # Test basic connectivity
        sources = client.list_sources()
        destinations = client.list_destinations()
        
        print(f"✅ Airbyte connection successful")
        print(f"   Sources: {len(sources)}")
        print(f"   Destinations: {len(destinations)}")
        
        return True
        
    except Exception as e:
        print(f"❌ Airbyte connection failed: {e}")
        return False

def test_config_loading():
    """Test configuration loading"""
    try:
        import yaml
        import re
        
        def substitute_env_vars(text):
            def replacer(match):
                var_expr = match.group(1)
                if ':' in var_expr:
                    var_name, default = var_expr.split(':', 1)
                    return os.getenv(var_name, default)
                return os.getenv(var_expr, '')
            return re.sub(r'\$\{([^}]+)\}', replacer, str(text))
        
        print("🔍 Testing config loading...")
        
        with open('dags/pipeline-config.yaml', 'r') as f:
            config_text = f.read()
        
        config_text = substitute_env_vars(config_text)
        config = yaml.safe_load(config_text)
        
        enabled_sources = [s for s in config['sources'] if s['enabled']]
        print(f"✅ Config loaded successfully")
        print(f"   Total sources: {len(config['sources'])}")
        print(f"   Enabled sources: {len(enabled_sources)}")
        
        for source in enabled_sources:
            print(f"   - {source['name']} ({source['type']})")
        
        return True
        
    except Exception as e:
        print(f"❌ Config loading failed: {e}")
        return False

def test_dag_syntax():
    """Test DAG syntax"""
    try:
        print("🔍 Testing DAG syntax...")
        
        # Try to import the DAG module
        import importlib.util
        spec = importlib.util.spec_from_file_location("dag_module", "dags/dynamic_airbyte_dag.py")
        dag_module = importlib.util.module_from_spec(spec)
        
        # This will fail if there are syntax errors
        spec.loader.exec_module(dag_module)
        
        print("✅ DAG syntax is valid")
        return True
        
    except Exception as e:
        print(f"❌ DAG syntax error: {e}")
        return False

if __name__ == "__main__":
    print("🧪 Debugging Airflow DAG and Airbyte...")
    
    tests = [
        ("Config Loading", test_config_loading),
        ("DAG Syntax", test_dag_syntax), 
        ("Airbyte Connection", test_airbyte_connection)
    ]
    
    results = []
    for test_name, test_func in tests:
        print(f"\n--- {test_name} ---")
        success = test_func()
        results.append((test_name, success))
    
    print(f"\n📊 Test Results:")
    for test_name, success in results:
        status = "✅" if success else "❌"
        print(f"   {status} {test_name}")
    
    all_passed = all(result[1] for result in results)
    print(f"\n{'🎉 All tests passed!' if all_passed else '💥 Some tests failed - check errors above'}")