#!/bin/bash

echo "🔍 Checking Airbyte status..."

# Check if Airbyte is responding
if curl -s http://localhost:8000/api/v1/health > /dev/null 2>&1; then
    echo "✅ Airbyte is running and healthy"
    exit 0
else
    echo "❌ Airbyte is not responding"
fi

# Check if abctl process exists
if pgrep -f "abctl" > /dev/null; then
    echo "⚠️ abctl process found but not responding - killing it"
    pkill -f "abctl"
    sleep 5
fi

echo "🚀 Starting Airbyte with abctl..."
abctl local install --no-browser

echo "⏳ Waiting for Airbyte to start..."
for i in {1..30}; do
    if curl -s http://localhost:8000/api/v1/health > /dev/null 2>&1; then
        echo "✅ Airbyte is now running!"
        exit 0
    fi
    echo "Attempt $i/30 - waiting..."
    sleep 10
done

echo "❌ Airbyte failed to start after 5 minutes"
exit 1