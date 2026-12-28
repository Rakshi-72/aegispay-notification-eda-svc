package com.aegispay.services.notification.adapters.in.kafka;

import com.aegispay.contract.events.v1.LedgerEventV1;
import com.aegispay.contract.events.v1.PaymentEventV1;
import com.aegispay.contract.events.v1.WebhookDeliveryV1;
import com.aegispay.contract.events.v1.WebhookReplayCommandV1;
import com.aegispay.contract.events.v2.PaymentEventV2;
import com.aegispay.sdk.context.RequestContextHolder;
import com.aegispay.sdk.core.IdGenerator;
import com.aegispay.sdk.core.RequestContext;
import com.aegispay.sdk.core.TenantId;
import com.aegispay.sdk.messaging.AvroBinaryCodec;
import com.aegispay.services.notification.application.NotificationProcessor;
import com.aegispay.services.notification.domain.WebhookDelivery;
import io.smallrye.common.annotation.Blocking;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.CompletionStage;
import org.eclipse.microprofile.reactive.messaging.Incoming;
import org.eclipse.microprofile.reactive.messaging.Message;

/**
 * Pure EDA Kafka consumers with manual offset acknowledgement after processing completes.
 */
@ApplicationScoped
public class NotificationEventConsumer {
    private final NotificationProcessor processor;

    @Inject
    public NotificationEventConsumer(NotificationProcessor processor) {
        this.processor = processor;
    }

    @Incoming("payment-events-in")
    @Blocking
    public CompletionStage<Void> onPaymentEvent(Message<byte[]> message) {
        PaymentEventV1 paymentEventV1 = AvroBinaryCodec.decode(message.getPayload(), PaymentEventV1.class);
        PaymentEventV2 paymentEventV2 = PaymentEventV1ToV2Upcaster.upcast(paymentEventV1);
        TenantId tenantId = new TenantId(paymentEventV2.getTenantId());
        String correlationId = paymentEventV2.getCorrelationId();
        runInContext(tenantId, correlationId, "kafka-payment", () -> processor.processDomainEvent(
                tenantId,
                correlationId,
                paymentEventV2.getEventId(),
                paymentEventV2.getEventType(),
                Map.of(
                        "eventId", paymentEventV2.getEventId(),
                        "paymentId", paymentEventV2.getPaymentId(),
                        "amount", paymentEventV2.getAmountDecimal(),
                        "currency", paymentEventV2.getCurrency())));
        return message.ack();
    }

    @Incoming("ledger-events-in")
    @Blocking
    public CompletionStage<Void> onLedgerEvent(Message<byte[]> message) {
        LedgerEventV1 event = AvroBinaryCodec.decode(message.getPayload(), LedgerEventV1.class);
        TenantId tenantId = new TenantId(event.getTenantId());
        String correlationId = event.getCorrelationId();
        String mappedEventType = "ENTRY_POSTED".equals(event.getEventType().name())
                ? "LEDGER_POSTED"
                : event.getEventType().name();
        runInContext(tenantId, correlationId, "kafka-ledger", () -> processor.processDomainEvent(
                tenantId,
                correlationId,
                event.getEventId(),
                mappedEventType,
                Map.of(
                        "eventId", event.getEventId(),
                        "paymentId", event.getPaymentId(),
                        "amount", event.getAmountDecimal(),
                        "currency", event.getCurrency())));
        return message.ack();
    }

    @Incoming("webhook-retry-1m-in")
    @Blocking
    public CompletionStage<Void> onRetry1m(Message<byte[]> message) {
        return handleRetry(message);
    }

    @Incoming("webhook-retry-10m-in")
    @Blocking
    public CompletionStage<Void> onRetry10m(Message<byte[]> message) {
        return handleRetry(message);
    }

    @Incoming("webhook-retry-1h-in")
    @Blocking
    public CompletionStage<Void> onRetry1h(Message<byte[]> message) {
        return handleRetry(message);
    }

    @Incoming("webhook-replay-cmd-in")
    @Blocking
    public CompletionStage<Void> onReplayCommand(Message<byte[]> message) {
        WebhookReplayCommandV1 replayCommand = AvroBinaryCodec.decode(message.getPayload(), WebhookReplayCommandV1.class);
        TenantId tenantId = new TenantId(replayCommand.getTenantId());
        runInContext(tenantId, replayCommand.getCorrelationId(), "kafka-replay-cmd",
                () -> processor.processReplayCommand(tenantId, replayCommand.getDeliveryId(), replayCommand.getRequestedBy()));
        return message.ack();
    }

    private CompletionStage<Void> handleRetry(Message<byte[]> message) {
        WebhookDeliveryV1 deliveryEvent = AvroBinaryCodec.decode(message.getPayload(), WebhookDeliveryV1.class);
        TenantId tenantId = new TenantId(deliveryEvent.getTenantId());
        WebhookDelivery delivery = new WebhookDelivery(
                deliveryEvent.getDeliveryId(),
                tenantId,
                deliveryEvent.getCorrelationId(),
                deliveryEvent.getSourceEventId(),
                deliveryEvent.getSourceEventType(),
                deliveryEvent.getTargetUrl(),
                deliveryEvent.getPayloadJson(),
                deliveryEvent.getAttempt(),
                deliveryEvent.getLastError());
        runInContext(tenantId, deliveryEvent.getCorrelationId(), "kafka-retry", () -> processor.processRetry(delivery));
        return message.ack();
    }

    private static void runInContext(TenantId tenantId, String correlationId, String principal, Runnable work) {
        String effectiveCorrelationId = (correlationId == null || correlationId.isBlank()) ? IdGenerator.newId() : correlationId;
        RequestContext requestContext = new RequestContext(
                tenantId, effectiveCorrelationId, null, IdGenerator.newId(), principal, "v1", null, Locale.ROOT);
        RequestContextHolder.runWith(requestContext, work);
    }
}
