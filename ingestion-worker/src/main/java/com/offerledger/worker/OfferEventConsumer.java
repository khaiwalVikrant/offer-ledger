package com.offerledger.worker;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class OfferEventConsumer
{

    private final OfferLedgerV1Writer writer;
    private final ObjectMapper objectMapper;

    public OfferEventConsumer(OfferLedgerV1Writer writer, ObjectMapper objectMapper)
    {
        this.writer = writer;
        this.objectMapper = objectMapper;
    }

    @KafkaListener(topics = "offer-events", groupId = "offer-ledger-workers")
    public void consume(String payload) throws Exception
    {
        OfferEvent event = objectMapper.readValue(payload, OfferEvent.class);
        writer.writeEvent(event);
    }
}
