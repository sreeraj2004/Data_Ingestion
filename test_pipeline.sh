#!/bin/bash
# Complete Pipeline Startup and Test Script

echo "🚀 Starting Dynamic Data Pipeline..."

# Set environment variables
echo "📋 Setting environment variables..."
source set_env.sh

# Check if services are running
echo "🔍 Checking service status..."

# Check Airbyte
if curl -s http://localhost:8000/health > /dev/null 2>&1; then
    echo "✅ Airbyte is running"
else
    echo "❌ Airbyte is not running - start with: ./start_pipeline.sh"
    exit 1
fi

# Check MinIO
if curl -s http://localhost:9000/minio/health/live > /dev/null 2>&1; then
    echo "✅ MinIO is running"
else
    echo "❌ MinIO is not running - start with: ./start_pipeline.sh"
    exit 1
fi

# Check Airflow
if curl -s http://localhost:8080/health > /dev/null 2>&1; then
    echo "✅ Airflow is running"
else
    echo "❌ Airflow is not running - start with: ./start_pipeline.sh"
    exit 1
fi

echo ""
echo "🎯 All services are running! Testing pipeline..."

# Test DAG syntax
echo "🔍 Testing DAG syntax..."
cd dags
python3 -m py_compile dynamic_airbyte_dag.py
if [ $? -eq 0 ]; then
    echo "✅ DAG syntax is valid"
else
    echo "❌ DAG has syntax errors"
    exit 1
fi
cd ..

# Test Airbyte connection
echo "🔍 Testing Airbyte API..."
response=$(curl -s -w "%{http_code}" http://localhost:8000/api/public/v1/workspaces -o /dev/null)
if [ "$response" = "200" ]; then
    echo "✅ Airbyte API is accessible"
else
    echo "❌ Airbyte API not accessible (HTTP $response)"
fi

# Test MinIO connection
echo "🔍 Testing MinIO API..."
response=$(curl -s -w "%{http_code}" http://localhost:9000/minio/health/live -o /dev/null)
if [ "$response" = "200" ]; then
    echo "✅ MinIO API is accessible"
else
    echo "❌ MinIO API not accessible (HTTP $response)"
fi

echo ""
echo "🎉 Pipeline is ready!"
echo ""
echo "📋 Next steps:"
echo "   1. Open Airflow: http://localhost:8080 (admin/admin)"
echo "   2. Find 'dynamic_airbyte_pipeline' DAG"
echo "   3. Enable and trigger the DAG"
echo "   4. Check Airbyte: http://localhost:8000"
echo "   5. Check MinIO: http://localhost:9001 (minioadmin/minioadmin)"
echo ""
echo "🔧 MongoDB integration is ready - just set your MongoDB credentials!"
echo "   export MONGODB_USER=your_user"
echo "   export MONGODB_PASSWORD=your_password"