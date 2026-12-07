package com.offerledger.api;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.cql.PreparedStatement;
import com.datastax.oss.driver.api.core.cql.Row;
import com.github.benmanes.caffeine.cache.AsyncLoadingCache;
import com.github.benmanes.caffeine.cache.Caffeine;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Repository;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.time.YearMonth;
import java.time.ZoneOffset;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;

@Repository
public class OfferQueryRepository {
    private static final Logger log = LoggerFactory.getLogger(OfferQueryRepository.class);
    private final CqlSession session;
    private final PreparedStatement selectRecentByCustomer;
    private final ConcurrentHashMap<String, Long> latestVersionMap = new ConcurrentHashMap<>();
    private volatile PreparedStatement selectRecentV2ByBucket;
    private final AsyncLoadingCache<String, List<OfferRecord>> offerCache = Caffeine.newBuilder()
            .maximumSize(10_000).expireAfterWrite(Duration.ofSeconds(30))
            .buildAsync((customerId, executor) -> loadRecentOffersFromCassandra(customerId).collectList().toFuture());

    public OfferQueryRepository(CqlSession session) {
        this.session = session;
        this.selectRecentByCustomer = session.prepare(
                "SELECT customer_id, event_ts, offer_id, event_version, offer_status, discount_amount, campaign_code " +
                        "FROM customer_offer_ledger_v1 WHERE customer_id = ? LIMIT 50"
        );
    }

    private PreparedStatement getOrPrepareSelectV2() {
        if (selectRecentV2ByBucket == null) {
            selectRecentV2ByBucket = session.prepare(
                    "SELECT customer_id, event_ts, offer_id, event_version, offer_status, discount_amount, campaign_code " +
                            "FROM customer_offer_ledger_v2 WHERE customer_id = ? AND bucket_time = ? LIMIT 50"
            );
        }
        return selectRecentV2ByBucket;
    }

    public Flux<OfferRecord> findRecentOffers(String customerId)
    {
        return Mono.fromFuture(() -> offerCache.get(customerId)).flatMapMany(Flux::fromIterable);
    }

    @KafkaListener(topics = "offer-events", groupId = "query-api-cache-invalidator")
    public void onKafkaOfferEvent(OfferRecord event) {
        latestVersionMap.compute(event.customerId(), (id, currentMax) -> {
            if(currentMax == null || event.eventVersion() > currentMax) {
                offerCache.synchronous().invalidate(id);
                return event.eventVersion();
            }
            log.info("Ignored out of order state evet v{} <= v{} for {}", event.eventVersion(), currentMax, id);
            return currentMax;
        });
    }

    private OfferRecord mapRow(Row row) {
        return new OfferRecord(
                row.getString("customer_id"),
                row.getInstant("event_ts"),
                row.getUuid("offer_id"),
                row.getLong("event_version"),
                row.getString("offer_status"),
                row.getBigDecimal("discount_amount"),
                row.getString("campaign_code")
        );
    }

    private void logWarnings(String customerId, List<String> warnings) {
        if (!warnings.isEmpty()) {
            log.warn("Cassandra ExecutionInfo warnings for customer {}: {}", customerId, warnings);
        } else {
            log.info("Cassandra ExecutionInfo checked for customer {}: 0 warnings (tombstones below threshold)", customerId);
        }
    }

    private Flux<OfferRecord> queryV2ByBucket(String customerId, String bucketTime) {
        return Mono.fromCompletionStage(() -> session.executeAsync(getOrPrepareSelectV2().bind(customerId, bucketTime)))
                .doOnNext(resultSet -> logWarnings(customerId, resultSet.getExecutionInfo().getWarnings()))
                .flatMapMany(resultSet -> Flux.fromIterable(resultSet.currentPage()))
                .map(this::mapRow);
    }

    private Flux<OfferRecord> queryLegacyV1(String customerId) {
        return Mono.fromCompletionStage(() -> session.executeAsync(selectRecentByCustomer.bind(customerId)))
                .doOnNext(resultSet -> logWarnings(customerId, resultSet.getExecutionInfo().getWarnings()))
                .flatMapMany(resultSet -> Flux.fromIterable(resultSet.currentPage()))
                .map(this::mapRow);
    }

    private Flux<OfferRecord> loadRecentOffersFromCassandra(String customerId) {
        String currentBucket = YearMonth.now(ZoneOffset.UTC).toString();
        return queryV2ByBucket(customerId, currentBucket)
                .switchIfEmpty(Flux.defer(() -> {
                    log.debug("v2 miss for legacy customer {}, falling back to v1", customerId);
                    return queryLegacyV1(customerId);
                }));
    }
}
