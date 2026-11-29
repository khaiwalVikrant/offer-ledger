#!/usr/bin/env bash
set -euo pipefail

docker exec -i ledger-cassandra-1 cqlsh -e "TRUNCATE offer_ledger_ks.customer_offer_ledger_v1;"

python3 - << 'PY'
import uuid, datetime

base_ts = datetime.datetime(2026, 11, 20, 10, 0, 0, tzinfo=datetime.timezone.utc)

lines = ["USE offer_ledger_ks;"]
for i in range(50):
    ts = (base_ts + datetime.timedelta(seconds=i)).strftime("%Y-%m-%dT%H:%M:%SZ")
    lines.append(
        f"INSERT INTO customer_offer_ledger_v1 (customer_id, event_ts, offer_id, event_version, offer_status, discount_amount, campaign_code) "
        f"VALUES ('cust-hot-1', '{ts}', {uuid.uuid4()}, {i+1}, 'ACTIVE', 20.00, 'PROMO20');"
    )
with open("/tmp/seed_batch_0.cql", "w") as f:
    f.write("\n".join(lines) + "\n")

# 16 batches x 5,000 tombstones = 150,000 tombstones across 16 SSTables
for b in range(30):
    lines = ["USE offer_ledger_ks;"]
    start = 50 + b * 5000
    for i in range(start, start + 5000):
        ts = (base_ts + datetime.timedelta(seconds=i)).strftime("%Y-%m-%dT%H:%M:%SZ")
        lines.append(
            f"DELETE FROM customer_offer_ledger_v1 WHERE customer_id = 'cust-hot-1' AND event_ts = '{ts}';"
        )
    with open(f"/tmp/seed_batch_{b+1}.cql", "w") as f:
        f.write("\n".join(lines) + "\n")
PY

for b in $(seq 0 30); do
  docker cp "/tmp/seed_batch_${b}.cql" "ledger-cassandra-1:/tmp/seed_batch_${b}.cql"
  docker exec -i ledger-cassandra-1 cqlsh -f "/tmp/seed_batch_${b}.cql"
  docker exec -i ledger-cassandra-1 nodetool flush offer_ledger_ks customer_offer_ledger_v1
  rm -f "/tmp/seed_batch_${b}.cql"
done

docker exec -i ledger-cassandra-1 nodetool disableautocompaction offer_ledger_ks customer_offer_ledger_v1
docker exec -i ledger-cassandra-2 nodetool disableautocompaction offer_ledger_ks customer_offer_ledger_v1
echo "Done: 50 live rows + 150,000 tombstones across 17 SSTables."
