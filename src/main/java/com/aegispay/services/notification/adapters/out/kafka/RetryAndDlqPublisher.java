package com.aegispay.services.notification.adapters.out.kafka;

import com.aegispay.contract.events.v1.WebhookDeliveryV1;
import com.aegispay.sdk.messaging.AvroBinaryCodec;
import com.aegispay.sdk.messaging.RetryTopicPolicy;
import com.aegispay.services.notification.application.NotificationPorts.RetryPublisherPort;
import com.aegispay.services.notification.domain.WebhookDelivery;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import java.time.Instant;
import org.eclipse.microprofile.reactive.messaging.Channel;
import org.eclipse.microprofile.reactive.messaging.Emitter;

@ApplicationScoped
public class RetryAndDlqPublisher implements RetryPublisherPort {
    private final Emitter<byte[]> retry1m;
    private final Emitter<byte[]> retry10m;
    private final Emitter<byte[]> retry1h;
    private final Emitter<byte[]> dlq;

    @Inject
    public RetryAndDlqPublisher(
            @Channel("webhook-retry-1m-out") Emitter<byte[]> retry1m,
            @Channel("webhook-retry-10m-out") Emitter<byte[]> retry10m,
            @Channel("webhook-retry-1h-out") Emitter<byte[]> retry1h,
            @Channel("webhook-dlq-out") Emitter<byte[]> dlq) {
        this.retry1m = retry1m;
        this.retry10m = retry10m;
        this.retry1h = retry1h;
        this.dlq = dlq;
    }

    @Override
    public void publishRetry(RetryTopicPolicy.Route route, WebhookDelivery delivery) {
        long nextAttemptAt = Instant.now().plus(route.delay()).toEpochMilli();
        byte[] encodedPayload = encode(delivery, nextAttemptAt);
        switch (route.topic()) {
            case RetryTopicPolicy.RETRY_1M -> retry1m.send(encodedPayload);
            case RetryTopicPolicy.RETRY_10M -> retry10m.send(encodedPayload);
            case RetryTopicPolicy.RETRY_1H -> retry1h.send(encodedPayload);
            default -> dlq.send(encodedPayload);
        }
    }

    @Override
    public void publishDlq(WebhookDelivery delivery) {
        dlq.send(encode(delivery, 0L));
    }

    public static byte[] encode(WebhookDelivery delivery, long nextAttemptAtEpochMs) {
        WebhookDeliveryV1 deliveryEvent = WebhookDeliveryV1.newBuilder()
                .setDeliveryId(delivery.deliveryId())
                .setSchemaVersion(1)
                .setTenantId(delivery.tenantId().value())
                .setCorrelationId(delivery.correlationId() == null ? delivery.deliveryId() : delivery.correlationId())
                .setSourceEventId(delivery.sourceEventId())
                .setSourceEventType(delivery.sourceEventType())
                .setTargetUrl(delivery.targetUrl())
                .setPayloadJson(delivery.payloadJson())
                .setAttempt(delivery.attempt())
                .setNextAttemptAtEpochMs(nextAttemptAtEpochMs)
                .setLastError(delivery.lastError())
                .build();
        return AvroBinaryCodec.encode(deliveryEvent, WebhookDeliveryV1.class);
    }
}
