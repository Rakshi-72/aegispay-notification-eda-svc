package com.aegispay.services.notification.adapters.in.kafka;

import com.aegispay.contract.events.v1.PaymentEventV1;
import com.aegispay.contract.events.v2.PaymentEventV2;

/**
 * Backward-compatible Avro event upcaster upgrading v1 payment events to the v2 schema in memory.
 */
public final class PaymentEventV1ToV2Upcaster {

    private PaymentEventV1ToV2Upcaster() {}

    public static PaymentEventV2 upcast(PaymentEventV1 paymentEventV1) {
        String derivedDecision = paymentEventV1.getRiskScore() == null
                ? null
                : (paymentEventV1.getRiskScore() >= 80 ? "BLOCK" : (paymentEventV1.getRiskScore() >= 40 ? "REVIEW" : "ALLOW"));
        return PaymentEventV2.newBuilder()
                .setEventId(paymentEventV1.getEventId())
                .setEventType(paymentEventV1.getEventType().name())
                .setSchemaVersion(2)
                .setOccurredAtEpochMs(paymentEventV1.getOccurredAtEpochMs())
                .setTenantId(paymentEventV1.getTenantId())
                .setCorrelationId(paymentEventV1.getCorrelationId())
                .setPaymentId(paymentEventV1.getPaymentId())
                .setCustomerId(paymentEventV1.getCustomerId())
                .setAmountDecimal(paymentEventV1.getAmountDecimal())
                .setCurrency(paymentEventV1.getCurrency())
                .setRiskScore(paymentEventV1.getRiskScore())
                .setRiskDecision(derivedDecision)
                .setMerchantOrderId(null)
                .setReason(paymentEventV1.getReason())
                .build();
    }
}
