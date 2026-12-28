package com.aegispay.services.notification.domain;

import com.aegispay.sdk.core.TenantId;
import java.util.Objects;

public record WebhookDelivery(
        String deliveryId,
        TenantId tenantId,
        String correlationId,
        String sourceEventId,
        String sourceEventType,
        String targetUrl,
        String payloadJson,
        int attempt,
        String lastError) {

    public WebhookDelivery {
        if (deliveryId == null || deliveryId.isBlank()) {
            throw new IllegalArgumentException("deliveryId must not be blank");
        }
        Objects.requireNonNull(tenantId, "tenantId must not be null");
        if (attempt < 1) {
            throw new IllegalArgumentException("attempt must be >= 1");
        }
    }

    public WebhookDelivery nextRetry(String error) {
        return new WebhookDelivery(
                deliveryId, tenantId, correlationId, sourceEventId, sourceEventType,
                targetUrl, payloadJson, attempt + 1, error);
    }

    public WebhookDelivery forReplay() {
        return new WebhookDelivery(
                deliveryId, tenantId, correlationId, sourceEventId, sourceEventType,
                targetUrl, payloadJson, 1, null);
    }

    public WebhookDelivery withError(String error) {
        return new WebhookDelivery(
                deliveryId, tenantId, correlationId, sourceEventId, sourceEventType,
                targetUrl, payloadJson, attempt, error);
    }
}
