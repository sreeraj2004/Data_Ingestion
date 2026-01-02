#!/bin/bash

# Setup Airbyte locally with no authentication
echo "Setting up Airbyte with --no-auth flag..."

# Create airbyte directory if it doesn't exist
mkdir -p airbyte
cd airbyte

# Download Airbyte
if [ ! -f "docker-compose.yaml" ]; then
    echo "Downloading Airbyte..."
    curl -LsfS https://get.airbyte.com | bash -s -- --no-auth
else
    echo "Airbyte already downloaded"
fi

# Start Airbyte services
echo "Starting Airbyte services..."
docker-compose up -d

echo "Airbyte is starting up..."
echo "Web UI will be available at: http://localhost:8000"
echo "API endpoint: http://localhost:8000/api/v1"
echo ""
echo "Wait 2-3 minutes for all services to be ready"