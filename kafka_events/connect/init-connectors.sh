#!/bin/sh
# --- Configuration ---
CONNECT_HOST=${CONNECT_HOST:-localhost}
CONNECT_PORT=${CONNECT_PORT:-8083}
ELASTIC_HOST=${ELASTIC_HOST:-es01}
ELASTIC_PORT=${ELASTIC_PORT:-9200}
ELASTIC_USER=${ELASTIC_USER:-elastic}
ELASTIC_PASSWORD=${ELASTIC_PASSWORD}
CLICKHOUSE_HOST=${CLICKHOUSE_HOST:-clickhouse-server}
CLICKHOUSE_PORT=${CLICKHOUSE_PORT:-8123}

ES_URL="https://$ELASTIC_HOST:$ELASTIC_PORT"
CH_URL="http://$CLICKHOUSE_HOST:$CLICKHOUSE_PORT"

echo "⏳ Waiting for Kafka Connect ($CONNECT_HOST:$CONNECT_PORT)..."
until curl -s "http://$CONNECT_HOST:$CONNECT_PORT/" | grep -q "version"; do
  sleep 3
done
echo "✅ Kafka Connect is ready!"

echo "⏳ Waiting for Elasticsearch ($ES_URL)..."
until curl -s -k -u "$ELASTIC_USER:$ELASTIC_PASSWORD" "$ES_URL/_cluster/health" | grep -q '"status"'; do
  sleep 3
done
echo "✅ Elasticsearch is ready!"

echo "⏳ Waiting for ClickHouse ($CH_URL)..."
until curl -s "$CH_URL/ping" | grep -q "Ok"; do
  sleep 3
done
echo "✅ ClickHouse is ready!"

# --- Apply Elasticsearch Template ---
echo "📝 Applying Elasticsearch index template..."
curl -s -k -u "$ELASTIC_USER:$ELASTIC_PASSWORD" -X PUT "$ES_URL/_index_template/user_interactions_template" \
  -H "Content-Type: application/json" \
  -d @/connect/templates/user_interactions_template.json
echo "\n✅ Index template applied."

# --- Register/Update Connectors ---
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