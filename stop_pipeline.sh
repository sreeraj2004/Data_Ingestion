#!/bin/bash

echo "🛑 Stopping Dynamic Data Pipeline..."

# Stop Docker Compose services
echo "🐳 Stopping Docker Compose services..."
docker-compose down

# Stop Airbyte with abctl
echo "📦 Stopping Airbyte..."
if command -v abctl &> /dev/null; then
    abctl local uninstall
else
    echo "⚠️  abctl not found, Airbyte may still be running"
fi

echo "✅ All services stopped!"