#!/bin/bash

echo "🔄 Restarting pipeline with test databases..."

# Stop everything first
echo "🛑 Stopping all services..."
docker-compose down -v
./check_airbyte.sh > /dev/null 2>&1 && pkill -f "abctl"

# Start with fresh databases
echo "🚀 Starting services with test databases..."
docker-compose up -d

# Wait for databases to be ready
echo "⏳ Waiting for databases to initialize..."
sleep 30

# Check MySQL
echo "🔍 Checking MySQL connection..."
for i in {1..10}; do
    if docker-compose exec -T mysql mysql -uroot -ppassword -e "SELECT 1;" > /dev/null 2>&1; then
        echo "✅ MySQL is ready"
        break
    fi
    echo "Attempt $i/10 - MySQL not ready yet..."
    sleep 5
done

# Check PostgreSQL
echo "🔍 Checking PostgreSQL connection..."
for i in {1..10}; do
    if docker-compose exec -T postgres psql -U airflow -d airflow -c "SELECT 1;" > /dev/null 2>&1; then
        echo "✅ PostgreSQL is ready"
        break
    fi
    echo "Attempt $i/10 - PostgreSQL not ready yet..."
    sleep 5
done

# Start Airbyte
echo "🚀 Starting Airbyte..."
./check_airbyte.sh

echo ""
echo "🎉 Pipeline restarted with test databases!"
echo ""
echo "📊 Access Points:"
echo "   • Airflow UI: http://localhost:8080 (admin/admin)"
echo "   • Airbyte UI: http://localhost:8000"
echo "   • MinIO UI:   http://localhost:9001 (minioadmin/minioadmin)"
echo ""
echo "🔧 Test Database Connections:"
echo "   • MySQL: localhost:3306 (root/password) - database: sales"
echo "   • PostgreSQL: localhost:5432 (airflow/airflow) - database: analytics"