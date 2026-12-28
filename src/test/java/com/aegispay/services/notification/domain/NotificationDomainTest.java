package com.aegispay.services.notification.domain;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.aegispay.contract.events.v1.PaymentEventType;
import com.aegispay.contract.events.v1.PaymentEventV1;
import com.aegispay.sdk.messaging.RetryTopicPolicy;
import com.aegispay.services.notification.adapters.in.kafka.PaymentEventV1ToV2Upcaster;
import java.util.Map;
import org.junit.jupiter.api.Test;

class NotificationDomainTest {

    @Test
    void rendersTemplatesSafelyAndUpcastsAvroV1ToV2() {
        WebhookTemplate tpl = new WebhookTemplate(
                "AUTHORIZED", "Auth", "{\"paymentId\":\"{{paymentId}}\",\"note\":\"{{note}}\"}");
        String rendered = tpl.render(Map.of("paymentId", "pay-1", "note", "a\"b\nc"));
        assertTrue(rendered.contains("a\\\"b\\nc"));

        assertEquals(RetryTopicPolicy.RETRY_1M, RetryTopicPolicy.nextRoute(1).topic());
        assertEquals(RetryTopicPolicy.RETRY_10M, RetryTopicPolicy.nextRoute(2).topic());
        assertEquals(RetryTopicPolicy.RETRY_1H, RetryTopicPolicy.nextRoute(3).topic());
        assertFalse(RetryTopicPolicy.nextRoute(3).deadLetter());
        assertTrue(RetryTopicPolicy.nextRoute(4).deadLetter());

        PaymentEventV1 v1 = PaymentEventV1.newBuilder()
                .setEventId("evt-1")
                .setEventType(PaymentEventType.AUTHORIZED)
                .setSchemaVersion(1)
                .setOccurredAtEpochMs(1700000000000L)
                .setTenantId("merchant-a")
                .setCorrelationId("corr-1")
                .setPaymentId("pay-1")
                .setCustomerId("cust-1")
                .setAmountDecimal("50.00")
                .setCurrency("USD")
                .setRiskScore(45)
                .build();
        var v2 = PaymentEventV1ToV2Upcaster.upcast(v1);
        assertEquals(2, v2.getSchemaVersion());
        assertEquals("AUTHORIZED", v2.getEventType());
        assertEquals("REVIEW", v2.getRiskDecision());
    }
}
