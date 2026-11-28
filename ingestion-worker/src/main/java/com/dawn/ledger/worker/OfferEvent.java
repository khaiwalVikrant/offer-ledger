package com.dawn.ledger.worker;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

public record OfferEvent(
    String customerId,
    Instant eventTs,
    UUID offerId,
    long eventVersion,
    String offerStatus,
    BigDecimal discountAmount,
    String campaignCode,
    String auditMetadata
) {}
