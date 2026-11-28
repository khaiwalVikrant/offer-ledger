#!/usr/bin/env bash
set -euo pipefail

echo "Seeding 50 active rows + 6,000 real tombstones into customer_offer_ledger_v1..."
python3 - << 'PY'
import uuid, datetime

cql_lines = ["USE offer_ledger_ks;"]
base_ts = datetime.datetime(2026, 11, 20, 10, 0, 0, tzinfo=datetime.timezone.utc)

# 1. Insert 50 valid active offers at OLDER timestamps (seconds 0..49)
for i in range(50):
    ts = (base_ts + datetime.timedelta(seconds=i)).strftime("%Y-%m-%dT%H:%M:%SZ")
    cql_lines.append(
        f"INSERT INTO customer_offer_ledger_v1 (customer_id, event_ts, offer_id, event_version, offer_status, discount_amount, campaign_code) "
        f"VALUES ('cust-hot-1', '{ts}', {uuid.uuid4()}, {i+1}, 'ACTIVE', 20.00, 'PROMO20');"
    )

# 2. Write 6,000 real row tombstones at NEWER timestamps (seconds 50..6049) so DESC scan hits them first
for i in range(50, 6050):
    ts = (base_ts + datetime.timedelta(seconds=i)).strftime("%Y-%m-%dT%H:%M:%SZ")
    cql_lines.append(
        f"DELETE FROM customer_offer_ledger_v1 WHERE customer_id = 'cust-hot-1' AND event_ts = '{ts}';"
    )

with open("/tmp/seed_tombstones.cql", "w") as f:
    f.write("\n".join(cql_lines) + "\n")
PY

docker exec -i dawn-cassandra-1 cqlsh -e "TRUNCATE offer_ledger_ks.customer_offer_ledger_v1;"
docker cp /tmp/seed_tombstones.cql dawn-cassandra-1:/tmp/seed_tombstones.cql
docker exec -i dawn-cassandra-1 cqlsh -f /tmp/seed_tombstones.cql
docker exec -i dawn-cassandra-1 nodetool flush offer_ledger_ks customer_offer_ledger_v1
rm -f /tmp/seed_tombstones.cql
echo "Done: 50 live rows + 6,000 tombstones flushed to SSTable."
