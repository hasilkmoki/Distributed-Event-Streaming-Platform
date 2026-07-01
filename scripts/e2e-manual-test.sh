#!/usr/bin/env bash
# StreamForge end-to-end manual test script
# Usage: bash scripts/e2e-manual-test.sh
#
# Prerequisites:
#   - API running: pnpm dev  (http://localhost:8080)
#   - PostgreSQL + Redis up
#   - jq installed (optional, for pretty output)

set -euo pipefail

API="${API_URL:-http://localhost:8080}"
TOPIC="${TOPIC:-orders.created}"
GROUP="${GROUP:-test-workers}"
DB="${DATABASE_URL:-postgresql://streamforge:streamforge@localhost:5432/streamforge}"

RED='\033[0;31m'
GREEN='\033[0;32m'
CYAN='\033[0;36m'
NC='\033[0m'

step() { echo -e "\n${CYAN}==> $1${NC}"; }
ok()   { echo -e "${GREEN}✓ $1${NC}"; }
fail() { echo -e "${RED}✗ $1${NC}"; exit 1; }

curl_json() {
  curl -sf -H 'Content-Type: application/json' "$@"
}

step "0. Health check"
curl -sf "$API/health" > /dev/null || fail "API not reachable at $API — run: pnpm dev"
ok "API is up"

# ---------------------------------------------------------------------------
step "1. Create topic (skip if exists)"
curl_json -X POST "$API/api/v1/topics" \
  -d "{\"name\":\"$TOPIC\",\"partition_count\":4}" > /dev/null 2>&1 || true
ok "Topic '$TOPIC' ready"

step "1b. Publish ONE message (verify PG + offset + Redis)"
BEFORE=$(psql "$DB" -tAc "SELECT COALESCE(SUM(message_count),0) FROM partitions p JOIN topics t ON t.id=p.topic_id WHERE t.name='$TOPIC';" 2>/dev/null || echo "?")
curl_json -X POST "$API/api/v1/publish" \
  -d "{\"topic\":\"$TOPIC\",\"key\":\"test-1\",\"payload\":{\"event\":\"single-test\",\"ts\":\"$(date -Iseconds)\"}}" | tee /tmp/sf-publish.json
AFTER=$(psql "$DB" -tAc "SELECT COALESCE(SUM(message_count),0) FROM partitions p JOIN topics t ON t.id=p.topic_id WHERE t.name='$TOPIC';" 2>/dev/null || echo "?")
echo "Messages in DB: before=$BEFORE after=$AFTER"
ok "Publish OK — check Redis with: redis-cli MONITOR  (then publish again)"

# ---------------------------------------------------------------------------
step "2. Create consumer group"
curl_json -X POST "$API/api/v1/groups" \
  -d "{\"group_id\":\"$GROUP\",\"assignment_strategy\":\"round_robin\"}" | tee /tmp/sf-group.json
ok "Consumer group '$GROUP' created"

# ---------------------------------------------------------------------------
step "3. Join 3 consumers + register + subscribe"
for MEMBER in worker-1 worker-2 worker-3; do
  curl_json -X POST "$API/api/v1/groups/join" \
    -d "{\"group_id\":\"$GROUP\",\"member_id\":\"$MEMBER\",\"topics\":[\"$TOPIC\"]}" > /dev/null

  curl_json -X POST "$API/api/v1/consumers/register" \
    -d "{\"group_id\":\"$GROUP\",\"member_id\":\"$MEMBER\",\"client_id\":\"e2e-$MEMBER\"}" > /dev/null 2>&1 || true

  curl_json -X POST "$API/api/v1/consumers/subscribe" \
    -d "{\"group_id\":\"$GROUP\",\"member_id\":\"$MEMBER\",\"topics\":[\"$TOPIC\"]}" > /dev/null

  ok "Member $MEMBER joined, registered, subscribed"
done

# ---------------------------------------------------------------------------
step "4. Batch publish 100 messages"
echo "Publishing 100 messages..."
for i in $(seq 1 100); do
  curl_json -X POST "$API/api/v1/publish" \
    -d "{\"topic\":\"$TOPIC\",\"key\":\"batch-$i\",\"payload\":{\"index\":$i,\"batch\":true}}" > /dev/null
done
PUBLISHED=$(psql "$DB" -tAc "SELECT COALESCE(SUM(message_count),0) FROM partitions p JOIN topics t ON t.id=p.topic_id WHERE t.name='$TOPIC';" 2>/dev/null || echo "?")
ok "Published 100 messages (total in topic partitions: $PUBLISHED)"

# ---------------------------------------------------------------------------
step "5. Consume + ACK all messages (3 workers)"
CONSUMED=0
for ROUND in $(seq 1 50); do
  for MEMBER in worker-1 worker-2 worker-3; do
    RESP=$(curl -sf "$API/api/v1/consume?group_id=$GROUP&member_id=$MEMBER&max_records=50" || echo "")
    COUNT=$(echo "$RESP" | grep -o '"record_count":[0-9]*' | cut -d: -f2 || echo 0)
    if [[ "${COUNT:-0}" -gt 0 ]]; then
      # Ack using next_offsets from response (requires jq)
      if command -v jq >/dev/null 2>&1; then
        OFFSETS=$(echo "$RESP" | jq -c '[.data.next_offsets[] | {topic, partition_index, offset: (.next_offset | tonumber)}]')
        curl_json -X POST "$API/api/v1/ack" \
          -d "{\"group_id\":\"$GROUP\",\"member_id\":\"$MEMBER\",\"offsets\":$OFFSETS}" > /dev/null
        CONSUMED=$((CONSUMED + COUNT))
      fi
    fi
  done
  # Stop early if nothing left
  LAG=$(curl -sf "$API/metrics" | grep -o '"total_lag":"[0-9]*"' | head -1 | tr -d '"' | cut -d: -f2 || echo 0)
  [[ "${LAG:-999}" == "0" ]] && break
done
ok "Consumed approximately $CONSUMED records (check metrics for exact count)"

# ---------------------------------------------------------------------------
step "6. Retry queue — force 1 failure"
# Publish a dedicated message for retry testing
curl_json -X POST "$API/api/v1/publish" \
  -d "{\"topic\":\"$TOPIC\",\"key\":\"retry-test\",\"payload\":{\"event\":\"retry-me\"}}" > /tmp/sf-retry-publish.json
RETRY_RESP=$(curl -sf "$API/api/v1/consume?group_id=$GROUP&member_id=worker-1&max_records=10")
if command -v jq >/dev/null 2>&1; then
  R_TOPIC=$(echo "$RETRY_RESP" | jq -r '.data.records[0].topic // empty')
  R_PART=$(echo "$RETRY_RESP" | jq -r '.data.records[0].partition_index // 0')
  R_OFFSET=$(echo "$RETRY_RESP" | jq -r '.data.records[0].offset // 0')
  if [[ -n "$R_TOPIC" ]]; then
    RETRY_RESULT=$(curl_json -X POST "$API/api/v1/retry" \
      -d "{\"group_id\":\"$GROUP\",\"member_id\":\"worker-1\",\"topic\":\"$R_TOPIC\",\"partition_index\":$R_PART,\"offset\":$R_OFFSET,\"failure_reason\":\"simulated processing exception\"}")
    echo "$RETRY_RESULT" | jq .
    RC=$(echo "$RETRY_RESULT" | jq -r '.data.retry_count // 0')
    [[ "$RC" == "1" ]] && ok "Retry count = 1" || echo "Retry count = $RC (expected 1)"
    curl -sf "$API/api/v1/retry/status?group_id=$GROUP&member_id=worker-1&topic=$TOPIC" | jq .
  fi
fi

# ---------------------------------------------------------------------------
step "7. DLQ — fail same message until moved (max 3 retries in platform)"
echo "NOTE: Platform caps retries at 3 (DEFAULT_DLQ_MAX_RETRIES), not 5."
curl_json -X POST "$API/api/v1/publish" \
  -d "{\"topic\":\"$TOPIC\",\"key\":\"dlq-test\",\"payload\":{\"event\":\"dlq-me\"}}" > /dev/null
DLQ_CONSUME=$(curl -sf "$API/api/v1/consume?group_id=$GROUP&member_id=worker-2&max_records=10")
if command -v jq >/dev/null 2>&1; then
  D_TOPIC=$(echo "$DLQ_CONSUME" | jq -r '.data.records[] | select(.key=="dlq-test") | .topic' | head -1)
  D_PART=$(echo "$DLQ_CONSUME" | jq -r '.data.records[] | select(.key=="dlq-test") | .partition_index' | head -1)
  D_OFFSET=$(echo "$DLQ_CONSUME" | jq -r '.data.records[] | select(.key=="dlq-test") | .offset' | head -1)
  if [[ -n "$D_TOPIC" ]]; then
    for ATTEMPT in 1 2 3; do
      echo "Retry attempt $ATTEMPT..."
      DLQ_RESULT=$(curl_json -X POST "$API/api/v1/retry" \
        -d "{\"group_id\":\"$GROUP\",\"member_id\":\"worker-2\",\"topic\":\"$D_TOPIC\",\"partition_index\":$D_PART,\"offset\":$D_OFFSET,\"failure_reason\":\"forced failure $ATTEMPT\"}")
      echo "$DLQ_RESULT" | jq '{status: .data.status, retry_count: .data.retry_count, max_retries: .data.max_retries, dlq_id: .data.dlq_id}'
      STATUS=$(echo "$DLQ_RESULT" | jq -r '.data.status')
      [[ "$STATUS" == "moved_to_dlq" ]] && ok "Message moved to DLQ on attempt $ATTEMPT" && break
    done
    curl -sf "$API/api/v1/dlq?group_id=$GROUP&topic=$TOPIC&status=pending" | jq '.data.messages | length as $n | "DLQ pending count: \($n)"'
  fi
fi

# ---------------------------------------------------------------------------
step "8. Monitoring — final metrics"
curl -sf "$API/metrics" | jq '.data | {
  active_topics: .entities.active_topics,
  messages_published: .throughput.messages_published_total,
  messages_consumed: .throughput.messages_consumed_total,
  retry_pending: .queues.retry_pending,
  dlq_pending: .queues.dlq_pending,
  active_consumers: .entities.active_consumers,
  active_groups: .entities.active_consumer_groups
}'

curl -sf "$API/system/status" | jq '.data.counts'

echo ""
echo "PostgreSQL checks:"
psql "$DB" -c "SELECT COUNT(*) AS message_rows FROM messages;" 2>/dev/null || true
psql "$DB" -c "SELECT status, COUNT(*) FROM message_retry_records GROUP BY status;" 2>/dev/null || true
psql "$DB" -c "SELECT status, COUNT(*) FROM dead_letter_messages WHERE deleted_at IS NULL GROUP BY status;" 2>/dev/null || true

ok "E2E test script finished — review output above"
