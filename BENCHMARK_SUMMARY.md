#Offer Ledger Performance Benchmark Summary

## Baseline (v1 STCS)

- P99 latency:>350ms
- Error rate:43.99%

## Phase 2(V1 LCS and BoundStatement.unset)

- P99 latency:>450ms
- Error rate:32%
- Outcome: ExecutionInfo tombstone warning logged and in-place compaction insufficient

## Phase 3 (v2 Monthly TWCS and Dual-write / Fallback)

- P99 latency:18ms
- Error rate:0%

## Phase 4(AsyncLoadingCache and version fence)

- P99 Latency:=10ms
- Error rate: 0%