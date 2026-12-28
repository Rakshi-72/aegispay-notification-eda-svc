package com.aegispay.services.notification.application;

import com.aegispay.sdk.core.IdGenerator;
import com.aegispay.sdk.core.TenantId;
import com.aegispay.sdk.messaging.RetryTopicPolicy;
import com.aegispay.sdk.observability.AuditLogger;
import com.aegispay.sdk.security.SsrfGuard;
import com.aegispay.sdk.security.WebhookSignature;
import com.aegispay.services.notification.application.NotificationPorts.RetryPublisherPort;
import com.aegispay.services.notification.application.NotificationPorts.TemplateCatalogPort;
import com.aegispay.services.notification.application.NotificationPorts.WebhookHttpClientPort;
import com.aegispay.services.notification.application.NotificationPorts.WebhookSecretsPort;
import com.aegispay.services.notification.application.NotificationPorts.WebhookStorePort;
import com.aegispay.services.notification.application.NotificationPorts.WebhookSubscriptionPort;
import com.aegispay.services.notification.domain.DeliveryOutcome;
import com.aegispay.services.notification.domain.WebhookDelivery;
import com.aegispay.services.notification.domain.WebhookTemplate;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import java.time.Instant;
import java.util.Map;
import java.util.Optional;
import org.jboss.logging.Logger;

@ApplicationScoped
public class NotificationProcessor {
    private static final Logger LOG = Logger.getLogger(NotificationProcessor.class);
    private static final String CONSUMER_NAME = "notification-eda-svc";

    private final TemplateCatalogPort templates;
    private final WebhookSubscriptionPort subscriptions;
    private final WebhookSecretsPort secrets;
    private final WebhookStorePort store;
    private final RetryPublisherPort retryPublisher;
    private final WebhookHttpClientPort httpClient;

    @Inject
    public NotificationProcessor(
            TemplateCatalogPort templates,
            WebhookSubscriptionPort subscriptions,
            WebhookSecretsPort secrets,
            WebhookStorePort store,
            RetryPublisherPort retryPublisher,
            WebhookHttpClientPort httpClient) {
        this.templates = templates;
        this.subscriptions = subscriptions;
        this.secrets = secrets;
        this.store = store;
        this.retryPublisher = retryPublisher;
        this.httpClient = httpClient;
    }

    public void processDomainEvent(
            TenantId tenantId,
            String correlationId,
            String eventId,
            String eventType,
            Map<String, String> variables) {
        if (!store.tryMarkEventProcessed(CONSUMER_NAME, eventId, tenantId)) {
            LOG.infof("Duplicate event ignored via inbox: eventId=%s", eventId);
            return;
        }
        Optional<String> targetUrl = subscriptions.resolveTargetUrl(tenantId);
        if (targetUrl.isEmpty()) {
            LOG.debugf("No webhook subscription configured for tenant=%s", tenantId);
            return;
        }
        String payload = templates.findByEventType(eventType)
                .map(template -> template.render(variables))
                .orElseGet(() -> fallbackPayload(eventId, eventType, variables));
        WebhookDelivery delivery = new WebhookDelivery(
                IdGenerator.newId(), tenantId, correlationId, eventId, eventType,
                targetUrl.get(), payload, 1, null);
        attemptDelivery(delivery);
    }

    public void processRetry(WebhookDelivery delivery) {
        attemptDelivery(delivery);
    }

    public void processReplayCommand(TenantId tenantId, String deliveryId, String requestedBy) {
        Optional<WebhookDelivery> found = store.findDeadLetter(tenantId, deliveryId);
        if (found.isEmpty()) {
            LOG.warnf("Replay command ignored; DLQ delivery not found: deliveryId=%s tenant=%s", deliveryId, tenantId);
            return;
        }
        WebhookDelivery replayed = found.get().forReplay();
        store.markReplayed(tenantId, deliveryId);
        AuditLogger.record("WEBHOOK_REPLAY", "WEBHOOK_DELIVERY", deliveryId, "STARTED");
        LOG.infof("Replaying DLQ webhook deliveryId=%s requestedBy=%s", deliveryId, requestedBy);
        attemptDelivery(replayed);
    }

    private void attemptDelivery(WebhookDelivery delivery) {
        // SSRF protection runs before signing or opening any outbound socket.
        try {
            SsrfGuard.validateOutboundUrl(delivery.targetUrl());
        } catch (SecurityException securityException) {
            sendToDlq(delivery, "SSRF blocked: " + securityException.getMessage());
            return;
        }

        String signature = WebhookSignature.signHeader(
                delivery.payloadJson(),
                Instant.now(),
                secrets.activeSecret(delivery.tenantId()),
                secrets.previousSecret(delivery.tenantId()));

        DeliveryOutcome outcome = httpClient.deliver(
                delivery.targetUrl(), delivery.payloadJson(), signature, delivery.correlationId());
        switch (outcome) {
            case DeliveryOutcome.Delivered(int statusCode) -> {
                store.recordDelivered(delivery, statusCode);
                AuditLogger.record("WEBHOOK_DELIVER", "WEBHOOK_DELIVERY", delivery.deliveryId(), "SUCCESS");
            }
            case DeliveryOutcome.PermanentFailure(String reason) -> sendToDlq(delivery, reason);
            case DeliveryOutcome.RetryableFailure(String reason) -> {
                RetryTopicPolicy.Route route = RetryTopicPolicy.nextRoute(delivery.attempt());
                if (route.deadLetter()) {
                    sendToDlq(delivery, reason);
                } else {
                    WebhookDelivery nextRetryDelivery = delivery.nextRetry(reason);
                    retryPublisher.publishRetry(route, nextRetryDelivery);
                    LOG.warnf("Scheduled webhook retry deliveryId=%s attempt=%d topic=%s reason=%s",
                            delivery.deliveryId(), nextRetryDelivery.attempt(), route.topic(), reason);
                }
            }
        }
    }

    private void sendToDlq(WebhookDelivery delivery, String reason) {
        WebhookDelivery failedDelivery = delivery.withError(reason);
        store.saveDeadLetter(failedDelivery, reason);
        retryPublisher.publishDlq(failedDelivery);
        AuditLogger.record("WEBHOOK_DLQ", "WEBHOOK_DELIVERY", delivery.deliveryId(), "DEAD_LETTER");
    }

    private static String fallbackPayload(String eventId, String eventType, Map<String, String> templateVariables) {
        WebhookTemplate fallback = new WebhookTemplate(
                eventType, eventType,
                "{\"event\":\"{{eventType}}\",\"eventId\":\"{{eventId}}\",\"paymentId\":\"{{paymentId}}\"}");
        return fallback.render(Map.of(
                "eventType", eventType,
                "eventId", eventId,
                "paymentId", templateVariables.getOrDefault("paymentId", "")));
    }
}
