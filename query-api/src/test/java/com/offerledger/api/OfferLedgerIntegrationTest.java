package com.offerledger.api;

import com.datastax.oss.driver.api.core.CqlSession;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.CassandraContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.math.BigDecimal;
import java.net.InetSocketAddress;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
@Testcontainers
class OfferLedgerIntegrationTest {

    @Container
    static final CassandraContainer<?> cassandra = new CassandraContainer<>("cassandra:4.1")
            .withExposedPorts(9042);

    @DynamicPropertySource
    static void registerProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.cassandra.contact-points", cassandra::getHost);
        registry.add("spring.cassandra.port", () -> cassandra.getMappedPort(9042));
        registry.add("spring.cassandra.local-datacenter", cassandra::getLocalDatacenter);
        registry.add("spring.cassandra.keyspace-name", () -> "offer_ledger_ks");
    }

    @BeforeAll
    static void initSchema() {
        try (CqlSession session = CqlSession.builder()
                .addContactPoint(new InetSocketAddress(cassandra.getHost(), cassandra.getMappedPort(9042)))
                .withLocalDatacenter(cassandra.getLocalDatacenter())
                .build()) {
            session.execute("CREATE KEYSPACE IF NOT EXISTS offer_ledger_ks " +
                    "WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}");
            session.execute("CREATE TABLE IF NOT EXISTS offer_ledger_ks.customer_offer_ledger_v1 (" +
                    "customer_id text, event_ts timestamp, offer_id uuid, event_version bigint, " +
                    "offer_status text, discount_amount decimal, campaign_code text, audit_metadata text, " +
                    "PRIMARY KEY ((customer_id), event_ts, offer_id)) WITH CLUSTERING ORDER BY (event_ts DESC)");
            session.execute(
                    "INSERT INTO offer_ledger_ks.customer_offer_ledger_v1 " +
                            "(customer_id, event_ts, offer_id, event_version, offer_status, discount_amount, campaign_code) " +
                            "VALUES ('cust-test-1', ?, ?, 1, 'ACTIVE', 15.00, 'WELCOME15')",
                    Instant.now(), UUID.randomUUID()
            );
            session.execute("""
                                CREATE TABLE IF NOT EXISTS offer_ledger_ks.customer_offer_ledger_v2 (
                        customer_id text,
                        bucket_time text,
                        event_ts timestamp,
                        offer_id uuid,
                        event_version bigint,
                        discount_amount decimal,
                        campaign_code text,
                        offer_status text,
                        PRIMARY KEY ((customer_id, bucket_time), event_ts, offer_id)
                    ) WITH CLUSTERING ORDER BY (event_ts DESC, offer_id ASC)
                      AND compaction = {
                          'class': 'TimeWindowCompactionStrategy',
                          'compaction_window_unit': 'DAYS',
                          'compaction_window_size': '1'
                      }
                      AND gc_grace_seconds = 86400
                    """);
        }
    }

    @Autowired
    private OfferQueryRepository repository;

    @Test
    void returnsActiveOffersForCustomer() {
        List<OfferRecord> results = repository.findRecentOffers("cust-test-1").collectList().block();
        assertThat(results).isNotEmpty();
        assertThat(results.getFirst().customerId()).isEqualTo("cust-test-1");
        assertThat(results.getFirst().discountAmount()).isEqualByComparingTo(new BigDecimal("15.00"));
    }
}
