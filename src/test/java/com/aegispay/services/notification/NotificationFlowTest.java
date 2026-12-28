package com.aegispay.services.notification;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.aegispay.contract.events.v1.PaymentEventType;
import com.aegispay.contract.events.v1.PaymentEventV1;
import com.aegispay.contract.events.v1.WebhookDeliveryV1;
import com.aegispay.contract.events.v1.WebhookReplayCommandV1;
import com.aegispay.sdk.messaging.AvroBinaryCodec;
import com.aegispay.sdk.security.WebhookSignature;
import com.aegispay.services.notification.domain.DeliveryOutcome;
import io.quarkus.test.junit.QuarkusTest;
import io.smallrye.reactive.messaging.memory.InMemoryConnector;
import io.smallrye.reactive.messaging.memory.InMemorySink;
import jakarta.enterprise.inject.Any;
import jakarta.inject.Inject;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.Test;

@QuarkusTest
class NotificationFlowTest {

    @Inject
    @Any
    InMemoryConnector connector;

    @Inject
    InMemoryNotificationAdapter adapter;

    @Test
    void deliversSignedWebhookDeduplicatesRoutesRetriesToDlqReplaysAndBlocksSsrf() {
        var paymentIn = connector.source("payment-events-in");
        var retry1mIn = connector.source("webhook-retry-1m-in");
        var retry10mIn = connector.source("webhook-retry-10m-in");
        var retry1hIn = connector.source("webhook-retry-1h-in");
        var replayIn = connector.source("webhook-replay-cmd-in");

        InMemorySink<byte[]> retry1mOut = connector.sink("webhook-retry-1m-out");
        InMemorySink<byte[]> retry10mOut = connector.sink("webhook-retry-10m-out");
        InMemorySink<byte[]> retry1hOut = connector.sink("webhook-retry-1h-out");
        InMemorySink<byte[]> dlqOut = connector.sink("webhook-dlq-out");

        retry1mOut.clear();
        retry10mOut.clear();
        retry1hOut.clear();
        dlqOut.clear();

        // 1. Happy path + dual-secret HMAC verification + inbox deduplication
        adapter.reset("https://93.184.216.34/webhook", new DeliveryOutcome.Delivered(200));
        byte[] evt1 = AvroBinaryCodec.encode(paymentEvent("evt-ok-1", "pay-1"), PaymentEventV1.class);
        paymentIn.send(evt1);
        paymentIn.send(evt1); // duplicate must be ignored via inbox
        await().atMost(Duration.ofSeconds(5)).until(() -> adapter.deliveredIds().size() == 1);
        assertEquals(1, adapter.calls().size());
        var call = adapter.calls().getFirst();
        assertTrue(WebhookSignature.verify(
                call.signatureHeader(), call.payloadJson(), Instant.now(), Duration.ofMinutes(5),
                List.of("active-secret-v2")));
        assertTrue(WebhookSignature.verify(
                call.signatureHeader(), call.payloadJson(), Instant.now(), Duration.ofMinutes(5),
                List.of("prev-secret-v1")));

        // 2. Retry ladder: 1m -> 10m -> 1h -> DLQ
        adapter.reset("https://93.184.216.34/webhook", new DeliveryOutcome.RetryableFailure("HTTP 503"));
        paymentIn.send(AvroBinaryCodec.encode(paymentEvent("evt-retry-1", "pay-2"), PaymentEventV1.class));
        await().atMost(Duration.ofSeconds(5)).until(() -> retry1mOut.received().size() == 1);
        retry1mIn.send(retry1mOut.received().getFirst().getPayload());
        await().atMost(Duration.ofSeconds(5)).until(() -> retry10mOut.received().size() == 1);
        retry10mIn.send(retry10mOut.received().getFirst().getPayload());
        await().atMost(Duration.ofSeconds(5)).until(() -> retry1hOut.received().size() == 1);
        retry1hIn.send(retry1hOut.received().getFirst().getPayload());
        await().atMost(Duration.ofSeconds(5)).until(() -> dlqOut.received().size() == 1);

        WebhookDeliveryV1 dlqRecord = AvroBinaryCodec.decode(
                dlqOut.received().getFirst().getPayload(), WebhookDeliveryV1.class);
        assertEquals(4, dlqRecord.getAttempt());

        // 3. Pure-EDA replay command topic recovers the DLQ delivery after merchant recovers
        adapter.reset("https://93.184.216.34/webhook", new DeliveryOutcome.Delivered(200));
        replayIn.send(AvroBinaryCodec.encode(WebhookReplayCommandV1.newBuilder()
                .setCommandId("cmd-1")
                .setSchemaVersion(1)
                .setTenantId("merchant-a")
                .setCorrelationId("corr-replay-1")
                .setDeliveryId(dlqRecord.getDeliveryId())
                .setRequestedBy("ops-cli")
                .setRequestedAtEpochMs(Instant.now().toEpochMilli())
                .build(), WebhookReplayCommandV1.class));
        await().atMost(Duration.ofSeconds(5)).until(() -> adapter.deliveredIds().size() == 1);

        // 4. SSRF protection routes metadata target directly to DLQ without HTTP call or retries
        adapter.reset("https://169.254.169.254/latest/meta-data", new DeliveryOutcome.Delivered(200));
        paymentIn.send(AvroBinaryCodec.encode(paymentEvent("evt-ssrf-1", "pay-3"), PaymentEventV1.class));
        await().atMost(Duration.ofSeconds(5)).until(() -> dlqOut.received().size() == 2);
        assertEquals(0, adapter.calls().size());
        WebhookDeliveryV1 ssrfDlq = AvroBinaryCodec.decode(
                dlqOut.received().get(1).getPayload(), WebhookDeliveryV1.class);
        assertTrue(ssrfDlq.getLastError().contains("SSRF blocked"));
    }

    private static PaymentEventV1 paymentEvent(String eventId, String paymentId) {
        return PaymentEventV1.newBuilder()
                .setEventId(eventId)
                .setEventType(PaymentEventType.AUTHORIZED)
                .setSchemaVersion(1)
                .setOccurredAtEpochMs(Instant.now().toEpochMilli())
                .setTenantId("merchant-a")
                .setCorrelationId("corr-" + eventId)
                .setPaymentId(paymentId)
                .setCustomerId("cust-1")
                .setAmountDecimal("75.00")
                .setCurrency("USD")
                .setRiskScore(12)
                .build();
    }
}
