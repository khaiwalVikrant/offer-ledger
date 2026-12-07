package com.offerledger.api;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

public record OfferRecord(
    String customerId,
    Instant eventTs,
    UUID offerId,
    long eventVersion,
    String offerStatus,
    BigDecimal discountAmount,
    String campaignCode
) {}
