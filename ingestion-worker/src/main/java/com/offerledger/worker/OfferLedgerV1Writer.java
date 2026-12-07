package com.offerledger.worker;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.cql.BoundStatement;
import com.datastax.oss.driver.api.core.cql.PreparedStatement;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Repository;

import java.time.Instant;
import java.time.YearMonth;
import java.time.ZoneOffset;

@Repository
public class OfferLedgerV1Writer {
    private static final Logger log = LoggerFactory.getLogger(OfferLedgerV1Writer.class);
    private final CqlSession session;
    private final PreparedStatement insertV1;
    private volatile PreparedStatement insertV2;

    public OfferLedgerV1Writer(CqlSession session) {
        this.session = session;
        this.insertV1 = session.prepare(
                "INSERT INTO customer_offer_ledger_v1 " +
                        "(customer_id, event_ts, offer_id, event_version, offer_status, discount_amount, campaign_code, audit_metadata) " +
                        "VALUES (?, ?, ?, ?, ?, ?, ?, ?)"
        );
    }

    private PreparedStatement getOrPrepareV2() {
        if (insertV2 == null) {
            insertV2 = session.prepare(
                    "INSERT INTO customer_offer_ledger_v2 " +
                            "(customer_id, bucket_time, event_ts, offer_id, event_version, offer_status, discount_amount, campaign_code) " +
                            "VALUES (?, ?, ?, ?, ?, ?, ?, ?)"
            );
        }
        return insertV2;
    }

    // Intentionally binds null values directly on partial updates, generating cell tombstones
    public void writeEvent(OfferEvent event) {
        BoundStatement bound = insertV1.bind(event.customerId(),
                event.eventTs(),event.offerId(),event.eventVersion(), event.offerStatus(),
                event.discountAmount(), event.campaignCode(), event.auditMetadata()
        );
        if(event.discountAmount() == null) bound=bound.unset(5);
        if(event.campaignCode() == null) bound=bound.unset(6);
        if(event.auditMetadata() == null) bound=bound.unset(7);
        session.execute(bound);

        String bucketTime = toUtcBucket(event.eventTs());
        String currentBucket = toUtcBucket(Instant.now());
        logInfo(bucketTime, currentBucket);
        BoundStatement bound2 = getOrPrepareV2().bind(
                event.customerId(), bucketTime, event.eventTs(), event.offerId(),
                event.eventVersion(),event.offerStatus(), event.discountAmount(), event.campaignCode()
        );

        if(event.discountAmount() == null) bound2=bound2.unset(6);
        if(event.campaignCode() == null) bound2=bound2.unset(7);
        session.execute(bound2);
    }

    private void logInfo(String bucketTime, String currentBucket) {
        if (!bucketTime.equals(currentBucket)) {
            log.info("Out-of-order historical bucket write detected: eventBucket={}, currentBucket={}", bucketTime, currentBucket);
        }
    }

    // Helper Methods
    private String toUtcBucket(Instant ts) {
        return YearMonth.from(ts.atZone(ZoneOffset.UTC)).toString();
    }


}
