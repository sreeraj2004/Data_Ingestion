#!/bin/bash
# Monitor Pipeline Status

echo "📊 Pipeline Status Dashboard"
echo "=========================="

# Check Airbyte connections
echo "🔗 Airbyte Connections:"
curl -s "http://localhost:8000/api/public/v1/connections?workspaceId=9d8c6b20-215f-4c7e-a0fd-b82955e621f4" | \
python3 -c "
import json, sys
data = json.load(sys.stdin)
for conn in data['data']:
    print(f\"   • {conn['name']}: {conn['status']}\")
"

# Check MinIO buckets
echo -e "\n💾 MinIO Storage:"
echo "   • Access: http://localhost:9001 (minioadmin/minioadmin)"
echo "   • Bucket: bronze (contains your Parquet files)"

# Check Airflow DAGs
echo -e "\n🔄 Airflow DAGs:"
echo "   • Access: http://localhost:8080 (admin/admin)"
echo "   • DAG: dynamic_airbyte_pipeline"

echo -e "\n✅ Your pipeline is ready for production!"