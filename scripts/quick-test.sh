#!/usr/bin/env bash
# StreamForge quick test — NO jq required
# Terminal 1 must be running: cd ~/project2 && npx pnpm@9.15.0 dev

set -e
API="${API:-http://localhost:8080}"

echo "Checking API..."
curl -sf "$API/health" > /dev/null || {
  echo "ERROR: API is NOT running on $API"
  echo "Open Terminal 1 and run:"
  echo "  cd ~/project2 && npx pnpm@9.15.0 dev"
  exit 1
}
echo "API is up."

echo ""
echo "=== 1. Publish one message ==="
curl -s -X POST "$API/api/v1/publish" \
  -H 'Content-Type: application/json' \
  -d '{"topic":"orders.created","key":"order-1","payload":{"order_id":"1","amount":99.99}}'
echo ""

echo ""
echo "=== 2. Create group ==="
curl -s -X POST "$API/api/v1/groups" \
  -H 'Content-Type: application/json' \
  -d '{"group_id":"test-workers","assignment_strategy":"round_robin"}'
echo ""

echo ""
echo "=== 3. Setup worker-1 ==="
curl -s -X POST "$API/api/v1/groups/join" \
  -H 'Content-Type: application/json' \
  -d '{"group_id":"test-workers","member_id":"worker-1","topics":["orders.created"]}'
echo ""
curl -s -X POST "$API/api/v1/consumers/register" \
  -H 'Content-Type: application/json' \
  -d '{"group_id":"test-workers","member_id":"worker-1","client_id":"app-1"}' || true
echo ""
curl -s -X POST "$API/api/v1/consumers/subscribe" \
  -H 'Content-Type: application/json' \
  -d '{"group_id":"test-workers","member_id":"worker-1","topics":["orders.created"]}'
echo ""

echo ""
echo "=== 4. Publish 10 messages (change to 100 if you want) ==="
for i in $(seq 1 10); do
  curl -sf -X POST "$API/api/v1/publish" \
    -H 'Content-Type: application/json' \
    -d "{\"topic\":\"orders.created\",\"key\":\"k-$i\",\"payload\":{\"index\":$i}}" > /dev/null \
    || { echo "Publish failed at message $i — is API still running?"; exit 1; }
done
echo "Published 10 messages."

echo ""
echo "=== 5. Consume (worker-1) ==="
curl -s "$API/api/v1/consume?group_id=test-workers&member_id=worker-1&max_records=50"
echo ""

echo ""
echo "=== 6. Metrics ==="
curl -s "$API/metrics"
echo ""

echo ""
echo "Done. Check PostgreSQL:"
echo '  psql "$DB" -c "SELECT COUNT(*) FROM messages;"'
