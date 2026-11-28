#!/usr/bin/env bash
set -euo pipefail

echo "Seeding active rows and 4,000+ tombstones into customer_offer_ledger_v1..."
python3 - << 'PY'
import subprocess, uuid, datetime

cql_lines = ["USE offer_ledger_ks;"]
base_ts = datetime.datetime(2026, 11, 20, 10, 0, 0, tzinfo=datetime.timezone.utc)

# Insert 50 valid active offers
for i in range(50):
    ts = (base_ts + datetime.timedelta(seconds=i)).strftime("%Y-%m-%dT%H:%M:%SZ")
    cql_lines.append(
        f"INSERT INTO customer_offer_ledger_v1 (customer_id, event_ts, offer_id, event_version, offer_status, discount_amount, campaign_code) "
        f"VALUES ('cust-hot-1', '{ts}', {uuid.uuid4()}, {i+1}, 'ACTIVE', 20.00, 'PROMO20');"
    )

# Insert 4,200 null-overwritten partial rows to generate cell tombstones
for i in range(50, 4250):
    ts = (base_ts + datetime.timedelta(seconds=i)).strftime("%Y-%m-%dT%H:%M:%SZ")
    cql_lines.append(
        f"INSERT INTO customer_offer_ledger_v1 (customer_id, event_ts, offer_id, event_version, offer_status, discount_amount, campaign_code, audit_metadata) "
        f"VALUES ('cust-hot-1', '{ts}', {uuid.uuid4()}, {i+1}, 'UPDATED', null, null, null);"
    )

with open("/tmp/seed_tombstones.cql", "w") as f:
    f.write("\n".join(cql_lines) + "\n")
PY

docker cp /tmp/seed_tombstones.cql dawn-cassandra-1:/tmp/seed_tombstones.cql
docker exec -i dawn-cassandra-1 cqlsh -f /tmp/seed_tombstones.cql
docker exec -i dawn-cassandra-1 nodetool flush offer_ledger_ks customer_offer_ledger_v1
rm -f /tmp/seed_tombstones.cql
echo "Seed and SSTable flush complete."
