#!/bin/bash

echo "Setting up Dynamic Data Pipeline with abctl (latest Airbyte)..."

# Check if abctl is installed
if ! command -v abctl &> /dev/null; then
    echo "Installing latest abctl..."
    curl -LsfS https://get.airbyte.com | bash -
    
    # Add to PATH for current session
    export PATH="$PATH:$HOME/.local/bin"
    echo 'export PATH="$PATH:$HOME/.local/bin"' >> ~/.bashrc
else
    echo "abctl found, checking version..."
    abctl version
fi

# Create required directories
mkdir -p dags logs plugins

# Copy DAG files to dags directory
cp dynamic_airbyte_dag.py dags/
cp airbyte_client.py dags/
cp pipeline-config.yaml dags/

# Set permissions
chmod -R 777 logs

# Create environment file
cat > .env << EOF
# Airflow
AIRFLOW_UID=50000
AIRFLOW_GID=0

# MinIO
MINIO_ACCESS_KEY=minioadmin
MINIO_SECRET_KEY=minioadmin
MINIO_ENDPOINT=http://localhost:9000
MINIO_BUCKET=bronze

# Database connections (for testing)
MYSQL_HOST=localhost
MYSQL_PORT=3306
MYSQL_DATABASE=sales
MYSQL_USER=root
MYSQL_PASSWORD=password

POSTGRES_HOST=localhost
POSTGRES_PORT=5432
POSTGRES_DATABASE=analytics
POSTGRES_USER=airflow
POSTGRES_PASSWORD=airflow

# Airbyte (abctl will run on localhost:8000)
AIRBYTE_HOST=localhost
AIRBYTE_PORT=8000
EOF

echo "Setup complete!"
echo ""
echo "To start the pipeline:"
echo "1. Start Airbyte: abctl local install --no-browser"
echo "2. Start other services: docker-compose up -d"
echo "3. Wait 2-3 minutes for all services to start"
echo "4. Access Airflow at: http://localhost:8080 (admin/admin)"
echo "5. Access Airbyte at: http://localhost:8000"
echo "6. Access MinIO at: http://localhost:9001 (minioadmin/minioadmin)"
echo ""
echo "Note: abctl will install the latest Airbyte version automatically"