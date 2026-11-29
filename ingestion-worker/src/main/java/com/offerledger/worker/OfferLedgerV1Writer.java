package com.offerledger.worker;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.cql.PreparedStatement;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Repository;

@Repository
public class OfferLedgerV1Writer
{
    private static final Logger log = LoggerFactory.getLogger(OfferLedgerV1Writer.class);
    private final CqlSession session;
    private final PreparedStatement insertV1;

    public OfferLedgerV1Writer(CqlSession session)
    {
        this.session = session;
        this.insertV1 = session.prepare(
            "INSERT INTO customer_offer_ledger_v1 " +
            "(customer_id, event_ts, offer_id, event_version, offer_status, discount_amount, campaign_code, audit_metadata) " +
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?)"
        );
    }

    // Intentionally binds null values directly on partial updates, generating cell tombstones
    public void writeEvent(OfferEvent event)
    {
        session.execute(insertV1.bind(
            event.customerId(),
            event.eventTs(),
            event.offerId(),
            event.eventVersion(),
            event.offerStatus(),
            event.discountAmount(),
            event.campaignCode(),
            event.auditMetadata()
        ));
    }
}
