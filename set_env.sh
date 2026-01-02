#!/bin/bash
# Environment Variables for Dynamic Pipeline

# MongoDB Configuration
export MONGODB_USER="admin"
export MONGODB_PASSWORD="password123"
export MONGODB_DATABASE="events"
export MONGODB_AUTH_SOURCE="admin"

# MySQL Configuration  
export MYSQL_HOST="localhost"
export MYSQL_PORT="3306"
export MYSQL_DATABASE="sales"
export MYSQL_USER="root"
export MYSQL_PASSWORD="password123"

# PostgreSQL Configuration
export POSTGRES_HOST="localhost"
export POSTGRES_PORT="5432"
export POSTGRES_DATABASE="analytics"
export POSTGRES_USER="postgres"
export POSTGRES_PASSWORD="password123"

# MinIO Configuration
export MINIO_ACCESS_KEY="minioadmin"
export MINIO_SECRET_KEY="minioadmin"
export MINIO_ENDPOINT="http://localhost:9000"
export MINIO_BUCKET="bronze"

# Airbyte Configuration
export AIRBYTE_HOST="localhost"
export AIRBYTE_PORT="8000"
export AIRBYTE_WORKSPACE_ID="9d8c6b20-215f-4c7e-a0fd-b82955e621f4"

# Kafka Configuration (if needed)
export KAFKA_BOOTSTRAP_SERVERS="localhost:9092"

echo "✅ Environment variables set for dynamic pipeline"
echo "📋 MongoDB: ${MONGODB_USER}@${MONGODB_DATABASE}"
echo "📋 MySQL: ${MYSQL_USER}@${MYSQL_DATABASE}"  
echo "📋 PostgreSQL: ${POSTGRES_USER}@${POSTGRES_DATABASE}"
echo "📋 MinIO: ${MINIO_BUCKET} bucket"