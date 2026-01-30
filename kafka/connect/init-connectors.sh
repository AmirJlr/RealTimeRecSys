#!/bin/sh
set -e

# --- Configuration ---
CONNECT_HOST=${CONNECT_HOST:-kafka_connect}
CONNECT_PORT=${CONNECT_PORT:-8083}
ELASTIC_HOST=${ELASTIC_HOST:-es01}
ELASTIC_PORT=${ELASTIC_PORT:-9200}
ELASTIC_USER=${ELASTIC_USER:-elastic}
ELASTIC_PASSWORD=${ELASTIC_PASSWORD}

ES_URL="https://$ELASTIC_HOST:$ELASTIC_PORT"
ES_AUTH="-u \"$ELASTIC_USER\":\"$ELASTIC_PASSWORD\" -k"

echo "⏳ Waiting for Kafka Connect ($CONNECT_HOST:$CONNECT_PORT)..."
until curl -s "http://$CONNECT_HOST:$CONNECT_PORT/" | grep -q "version"; do
  sleep 3
done
echo "✅ Kafka Connect is ready!"

echo "⏳ Waiting for Elasticsearch ($ES_URL)..."
until curl -s $ES_AUTH "$ES_URL/_cluster/health" | grep -q '"status"'; do
  sleep 3
done
echo "✅ Elasticsearch is ready!"

# --- Apply Elasticsearch Template ---
echo "📝 Applying Elasticsearch index template..."
curl -s $ES_AUTH -X PUT "$ES_URL/_index_template/user_interactions_template" \
  -H "Content-Type: application/json" \
  -d @/connect/templates/user_interactions_template.json
echo "\n✅ Index template applied."

# --- Register/Update Connectors ---
# در روش PUT آدرس باید شامل نام کانتور در انتهای URL باشد
echo "🚀 Syncing ClickHouse Sink connector..."
curl -s -X PUT "http://$CONNECT_HOST:$CONNECT_PORT/connectors/clickhouse-sink/config" \
  -H "Content-Type: application/json" \
  -d @/connect/connectors/clickhouse-sink.json

echo "\n🚀 Syncing Elasticsearch Sink connector..."
curl -s -X PUT "http://$CONNECT_HOST:$CONNECT_PORT/connectors/elasticsearch-sink/config" \
  -H "Content-Type: application/json" \
  -d @/connect/connectors/es-sink.json

echo "\n--------------------------------------------------"
echo "🎉 Pipeline synchronization complete!"
echo "--------------------------------------------------"