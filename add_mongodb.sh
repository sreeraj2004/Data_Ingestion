#!/bin/bash
# Add MongoDB to your pipeline

echo "🍃 Adding MongoDB to pipeline..."

# Add MongoDB to docker-compose.yml
cat >> docker-compose.yml << 'EOF'

  mongodb:
    image: mongo:7
    container_name: mongodb
    ports:
      - "27017:27017"
    environment:
      MONGO_INITDB_ROOT_USERNAME: admin
      MONGO_INITDB_ROOT_PASSWORD: password123
      MONGO_INITDB_DATABASE: events
    volumes:
      - mongodb_data:/data/db
    networks:
      - airflow

volumes:
  mongodb_data:
EOF

# Start MongoDB
docker-compose up -d mongodb

# Set MongoDB environment variables
export MONGODB_USER="admin"
export MONGODB_PASSWORD="password123" 
export MONGODB_DATABASE="events"

echo "✅ MongoDB added! Restart your DAG to include it."