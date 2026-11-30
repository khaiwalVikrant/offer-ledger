CREATE KEYSPACE IF NOT EXISTS offer_ledger_ks
    WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2};

USE offer_ledger_ks;

CREATE TABLE IF NOT EXISTS customer_offer_ledger_v1 (
                                                        customer_id text,
                                                        event_ts timestamp,
                                                        offer_id uuid,
                                                        event_version bigint,
                                                        offer_status text,
                                                        discount_amount decimal,
                                                        campaign_code text,
                                                        audit_metadata text,
                                                        PRIMARY KEY ((customer_id), event_ts, offer_id)
) WITH CLUSTERING ORDER BY (event_ts DESC)
   AND compaction = {'class': 'SizeTieredCompactionStrategy'}
   AND gc_grace_seconds = 864000; // 10 days