#!/bin/sh
set -e

CONNECT_HOST=${CONNECT_HOST:-kafka_connect}
CONNECT_PORT=${CONNECT_PORT:-8083}
ELASTIC_HOST=${ELASTIC_HOST:-es01}
ELASTIC_PORT=${ELASTIC_PORT:-9200}
ELASTIC_USER=${ELASTIC_USER:-elastic}
ELASTIC_PASSWORD=${ELASTIC_PASSWORD}

ES_URL="https://$ELASTIC_HOST:$ELASTIC_PORT"
ES_AUTH="-u $ELASTIC_USER:$ELASTIC_PASSWORD -k" # -k for insecure SSL in local dev

echo "Waiting for Kafka Connect..."
until curl -s "http://$CONNECT_HOST:$CONNECT_PORT/" | grep "version"; do
  sleep 3
done
echo "Kafka Connect ready!"

echo "Waiting for Elasticsearch..."
until curl -s $ES_AUTH "$ES_URL/_cluster/health" | grep -q '"status"'; do
  sleep 3
done
echo "Elasticsearch ready!"

# ---------------------------
# Apply Elasticsearch template
# ---------------------------
echo "Applying Elasticsearch index template..."
curl -s $ES_AUTH -X PUT "$ES_URL/_index_template/user_interactions_template" \
  -H "Content-Type: application/json" \
  -d @/connect/templates/user_interactions_template.json
echo "Template applied."

# ---------------------------
# Register ClickHouse Sink Connector
# ---------------------------
echo "Registering ClickHouse Sink connector..."
curl -s -X POST "http://$CONNECT_HOST:$CONNECT_PORT/connectors" \
  -H "Content-Type: application/json" \
  -d @/connect/connectors/clickhouse-sink.json
echo "ClickHouse connector registered."

# ---------------------------
# Register Elasticsearch Sink Connector
# ---------------------------
echo "Registering Elasticsearch Sink connector..."
curl -s -X POST "http://$CONNECT_HOST:$CONNECT_PORT/connectors" \
  -H "Content-Type: application/json" \
  -d @/connect/connectors/es-sink.json
echo "Elasticsearch connector registered."

echo "All connectors and templates are ready!"
