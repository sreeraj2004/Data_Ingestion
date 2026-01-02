#!/bin/bash

echo "🚀 Starting Dynamic Data Pipeline..."

# Function to check if a service is running
check_service() {
    local url=$1
    local name=$2
    local max_attempts=30
    local attempt=1
    
    echo "Waiting for $name to be ready..."
    while [ $attempt -le $max_attempts ]; do
        if curl -s $url > /dev/null 2>&1; then
            echo "✅ $name is ready!"
            return 0
        fi
        echo "⏳ Attempt $attempt/$max_attempts - $name not ready yet..."
        sleep 10
        ((attempt++))
    done
    echo "❌ $name failed to start after $max_attempts attempts"
    return 1
}

# Start Airbyte with abctl (latest version)
echo "📦 Starting Airbyte with abctl..."
if ! command -v abctl &> /dev/null; then
    echo "❌ abctl not found. Please run ./setup_pipeline.sh first"
    exit 1
fi

# Check and start Airbyte
./check_airbyte.sh
if [ $? -ne 0 ]; then
    echo "❌ Failed to start Airbyte"
    exit 1
fi

# Start Docker Compose services
echo "🐳 Starting Docker Compose services..."
docker-compose up -d

# Wait for services to be ready
echo "⏳ Waiting for services to start..."

# Check Airbyte (wait for abctl to finish installation)
echo "Waiting for Airbyte to be ready..."
check_service "http://localhost:8000/api/v1/health" "Airbyte"

# Check MinIO
check_service "http://localhost:9001" "MinIO"

# Check Airflow
check_service "http://localhost:8080/health" "Airflow"

echo ""
echo "🎉 All services are ready!"
echo ""
echo "📊 Access Points:"
echo "   • Airflow UI: http://localhost:8080 (admin/admin)"
echo "   • Airbyte UI: http://localhost:8000"
echo "   • MinIO UI:   http://localhost:9001 (minioadmin/minioadmin)"
echo ""
echo "🔧 Next Steps:"
echo "   1. Go to Airflow UI and enable the 'dynamic_airbyte_pipeline' DAG"
echo "   2. Trigger the DAG to create Airbyte sources and connections"
echo "   3. Monitor the pipeline execution in both Airflow and Airbyte"
echo ""
echo "📝 To stop all services: ./stop_pipeline.sh"