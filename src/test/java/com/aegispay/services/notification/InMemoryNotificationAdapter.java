package com.aegispay.services.notification;

import com.aegispay.sdk.core.TenantId;
import com.aegispay.services.notification.application.NotificationPorts.WebhookHttpClientPort;
import com.aegispay.services.notification.application.NotificationPorts.WebhookSecretsPort;
import com.aegispay.services.notification.application.NotificationPorts.WebhookStorePort;
import com.aegispay.services.notification.application.NotificationPorts.WebhookSubscriptionPort;
import com.aegispay.services.notification.domain.DeliveryOutcome;
import com.aegispay.services.notification.domain.WebhookDelivery;
import jakarta.annotation.Priority;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Alternative;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

@Alternative
@Priority(1)
@ApplicationScoped
public class InMemoryNotificationAdapter
        implements WebhookStorePort, WebhookSubscriptionPort, WebhookSecretsPort, WebhookHttpClientPort {

    public record CapturedCall(String targetUrl, String payloadJson, String signatureHeader, String correlationId) {}

    private final Set<String> inbox = ConcurrentHashMap.newKeySet();
    private final Map<String, WebhookDelivery> dlq = new ConcurrentHashMap<>();
    private final List<CapturedCall> calls = new CopyOnWriteArrayList<>();
    private final List<String> deliveredIds = new CopyOnWriteArrayList<>();
    private volatile String targetUrl = "https://93.184.216.34/webhook";
    private volatile DeliveryOutcome nextOutcome = new DeliveryOutcome.Delivered(200);

    public void reset(String url, DeliveryOutcome outcome) {
        this.targetUrl = url;
        this.nextOutcome = outcome;
        this.calls.clear();
        this.deliveredIds.clear();
    }

    public List<CapturedCall> calls() {
        return calls;
    }

    public List<String> deliveredIds() {
        return deliveredIds;
    }

    @Override
    public boolean tryMarkEventProcessed(String consumerName, String eventId, TenantId tenantId) {
        return inbox.add(consumerName + ":" + eventId);
    }

    @Override
    public void recordDelivered(WebhookDelivery delivery, int statusCode) {
        deliveredIds.add(delivery.deliveryId());
    }

    @Override
    public void saveDeadLetter(WebhookDelivery delivery, String reason) {
        dlq.put(delivery.tenantId().value() + ":" + delivery.deliveryId(), delivery);
    }

    @Override
    public Optional<WebhookDelivery> findDeadLetter(TenantId tenantId, String deliveryId) {
        return Optional.ofNullable(dlq.get(tenantId.value() + ":" + deliveryId));
    }

    @Override
    public void markReplayed(TenantId tenantId, String deliveryId) {
        dlq.remove(tenantId.value() + ":" + deliveryId);
    }

    @Override
    public Optional<String> resolveTargetUrl(TenantId tenantId) {
        return Optional.ofNullable(targetUrl);
    }

    @Override
    public String activeSecret(TenantId tenantId) {
        return "active-secret-v2";
    }

    @Override
    public String previousSecret(TenantId tenantId) {
        return "prev-secret-v1";
    }

    @Override
    public DeliveryOutcome deliver(
            String targetUrl, String payloadJson, String signatureHeader, String correlationId) {
        calls.add(new CapturedCall(targetUrl, payloadJson, signatureHeader, correlationId));
        return nextOutcome;
    }
}
