#!/bin/sh
# --- Configuration ---
CONNECT_HOST=${CONNECT_HOST:-kafka_connect}
CONNECT_PORT=${CONNECT_PORT:-8083}
MAX_WAIT_SECONDS=${MAX_WAIT_SECONDS:-120}
WAIT_INTERVAL_SECONDS=${WAIT_INTERVAL_SECONDS:-5}

ELASTIC_HOST=${ELASTIC_HOST:-es01}
ELASTIC_PORT=${ELASTIC_PORT:-9200}
ELASTIC_PROTOCOL=${ELASTIC_PROTOCOL:-https}
ELASTIC_USER=${ELASTIC_USER:-elastic}
ELASTIC_PASSWORD=${ELASTIC_PASSWORD}

CLICKHOUSE_HOST=${CLICKHOUSE_HOST:-clickhouse-server}
CLICKHOUSE_HTTP_PORT=${CLICKHOUSE_HTTP_PORT:-8123}
CLICKHOUSE_DB=${CLICKHOUSE_DB:-analytics_db}
CLICKHOUSE_USER=${CLICKHOUSE_USER}
CLICKHOUSE_PASSWORD=${CLICKHOUSE_PASSWORD}

ES_URL="$ELASTIC_PROTOCOL://$ELASTIC_HOST:$ELASTIC_PORT"
CH_URL="http://$CLICKHOUSE_HOST:$CLICKHOUSE_HTTP_PORT"
CONNECT_URL="http://$CONNECT_HOST:$CONNECT_PORT"

waited=0
echo "Waiting for Kafka Connect ($CONNECT_URL)..."
while [ "$waited" -lt "$MAX_WAIT_SECONDS" ]; do
  if curl -s -f "$CONNECT_URL/connector-plugins" >/dev/null 2>&1; then
    echo "Kafka Connect is ready."
    break
  fi
  echo "Waiting... (${waited}s)"
  waited=$((waited + WAIT_INTERVAL_SECONDS))
  sleep "$WAIT_INTERVAL_SECONDS"
done

if [ "$waited" -ge "$MAX_WAIT_SECONDS" ]; then
  echo "Error: Kafka Connect did not become ready in time."
  exit 1
fi

if [ -n "$ELASTIC_PASSWORD" ]; then
  waited=0
  echo "Waiting for Elasticsearch ($ES_URL)..."
  while [ "$waited" -lt "$MAX_WAIT_SECONDS" ]; do
    if curl -s -k -u "$ELASTIC_USER:$ELASTIC_PASSWORD" "$ES_URL/_cluster/health" | grep -q '"status"'; then
      echo "Elasticsearch is ready."
      break
    fi
    echo "Waiting... (${waited}s)"
    waited=$((waited + WAIT_INTERVAL_SECONDS))
    sleep "$WAIT_INTERVAL_SECONDS"
  done
else
  echo "Error: ELASTIC_PASSWORD is not set."
  exit 1
fi

if [ "$waited" -ge "$MAX_WAIT_SECONDS" ]; then
  echo "Error: Elasticsearch did not become ready in time."
  exit 1
fi

if [ -n "$CLICKHOUSE_USER" ] && [ -n "$CLICKHOUSE_PASSWORD" ]; then
  waited=0
  echo "Waiting for ClickHouse ($CH_URL)..."
  while [ "$waited" -lt "$MAX_WAIT_SECONDS" ]; do
    if curl -s -u "$CLICKHOUSE_USER:$CLICKHOUSE_PASSWORD" "$CH_URL/ping" | grep -q "Ok"; then
      echo "ClickHouse is ready."
      break
    fi
    echo "Waiting... (${waited}s)"
    waited=$((waited + WAIT_INTERVAL_SECONDS))
    sleep "$WAIT_INTERVAL_SECONDS"
  done
else
  echo "Error: CLICKHOUSE_USER / CLICKHOUSE_PASSWORD is not set."
  exit 1
fi

if [ "$waited" -ge "$MAX_WAIT_SECONDS" ]; then
  echo "Error: ClickHouse did not become ready in time."
  exit 1
fi

# --- Ensure ClickHouse Target Table Exists ---
echo "Ensuring ClickHouse table exists (${CLICKHOUSE_DB}.raw_events)..."
curl -sS -u "$CLICKHOUSE_USER:$CLICKHOUSE_PASSWORD" \
  -H "Content-Type: text/plain" \
  --data-binary "
CREATE TABLE IF NOT EXISTS ${CLICKHOUSE_DB}.raw_events
(
  event_id String,
  session_id String,
  user_id String,
  item_id String,
  event_type String,
  event_time DateTime64(3, 'Asia/Tehran'),
  event_source String,
  user_age_group String,
  user_gender String,
  user_member_since DateTime64(3, 'Asia/Tehran'),
  item_category String,
  item_subcategory String,
  item_brand Nullable(String),
  item_rating Nullable(Float64),
  item_stock_status String,
  base_price Float64,
  final_price Nullable(Float64),
  discount_percent Nullable(Int32),
  currency String,
  platform String,
  country String,
  device_type String,
  browser Nullable(String),
  is_late_event UInt8,
  preferred_category_action UInt8,
  processing_time DateTime64(3, 'Asia/Tehran')
)
ENGINE = MergeTree
PARTITION BY toDate(event_time)
ORDER BY (event_time, user_id, item_id)
" \
  "$CH_URL/?database=$CLICKHOUSE_DB" >/dev/null
echo "ClickHouse table is ready."

# --- Apply Elasticsearch Template ---
echo "Applying Elasticsearch index template..."
template_status=$(curl -sS -k -u "$ELASTIC_USER:$ELASTIC_PASSWORD" -o /tmp/es_template_response.json -w "%{http_code}" \
  -X PUT "$ES_URL/_index_template/user_interactions_template" \
  -H "Content-Type: application/json" \
  -d @/connect/templates/user_interactions_template.json)
echo "Elasticsearch template status: $template_status"
cat /tmp/es_template_response.json || true
echo ""
echo "Index template applied."

manage_connector() {
  NAME="$1"
  FILE="$2"

  if curl -s "$CONNECT_URL/connectors/$NAME" | grep -q "\"name\""; then
    echo "Updating connector: $NAME"
    curl -sS -X PUT -H "Content-Type: application/json" --data-binary @"$FILE" "$CONNECT_URL/connectors/$NAME/config" >/dev/null
  else
    echo "Creating connector: $NAME"
    config_json=$(cat "$FILE")
    curl -sS -X POST -H "Content-Type: application/json" \
      --data-binary "{\"name\":\"$NAME\",\"config\":$config_json}" \
      "$CONNECT_URL/connectors" >/dev/null
  fi
}

echo "Syncing connectors..."
manage_connector "clickhouse-sink" "/connect/connectors/clickhouse-sink.json"
manage_connector "elasticsearch-sink" "/connect/connectors/es-sink.json"

sleep 10
for NAME in clickhouse-sink elasticsearch-sink; do
  status_json=$(curl -s "$CONNECT_URL/connectors/$NAME/status")
  if echo "$status_json" | grep -q '"state":"FAILED"'; then
    echo "$NAME status: FAILED"
    echo "Restarting connector: $NAME"
    curl -sS -X POST "$CONNECT_URL/connectors/$NAME/restart" >/dev/null || true
  else
    echo "$NAME status: OK"
  fi
done

echo "Setup complete."
