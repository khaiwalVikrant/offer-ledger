package com.offerledger.api;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.cql.PreparedStatement;
import com.datastax.oss.driver.api.core.cql.Row;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Repository;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

@Repository
public class OfferQueryRepository
{
    private static final Logger log = LoggerFactory.getLogger(OfferQueryRepository.class);
    private final CqlSession session;
    private final PreparedStatement selectRecentByCustomer;

    public OfferQueryRepository(CqlSession session)
    {
        this.session = session;
        this.selectRecentByCustomer = session.prepare(
            "SELECT customer_id, event_ts, offer_id, event_version, offer_status, discount_amount, campaign_code " +
            "FROM customer_offer_ledger_v1 WHERE customer_id = ? LIMIT 50"
        );
    }

    public Flux<OfferRecord> findRecentOffers(String customerId)
    {
        return Mono.fromCompletionStage(() -> session.executeAsync(selectRecentByCustomer.bind(customerId)))
            .flatMapMany(resultSet -> Flux.fromIterable(resultSet.currentPage()))
            .map(this::mapRow);
    }

    private OfferRecord mapRow(Row row)
    {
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
}
