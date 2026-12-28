package com.aegispay.services.notification.application;

import com.aegispay.sdk.core.TenantId;
import com.aegispay.sdk.messaging.RetryTopicPolicy;
import com.aegispay.services.notification.domain.DeliveryOutcome;
import com.aegispay.services.notification.domain.WebhookDelivery;
import com.aegispay.services.notification.domain.WebhookTemplate;
import java.util.Optional;

public final class NotificationPorts {

    private NotificationPorts() {}

    public interface TemplateCatalogPort {
        Optional<WebhookTemplate> findByEventType(String eventType);
    }

    public interface WebhookSubscriptionPort {
        Optional<String> resolveTargetUrl(TenantId tenantId);
    }

    public interface WebhookSecretsPort {
        String activeSecret(TenantId tenantId);

        String previousSecret(TenantId tenantId);
    }

    public interface WebhookStorePort {
        boolean tryMarkEventProcessed(String consumerName, String eventId, TenantId tenantId);

        void recordDelivered(WebhookDelivery delivery, int statusCode);

        void saveDeadLetter(WebhookDelivery delivery, String reason);

        Optional<WebhookDelivery> findDeadLetter(TenantId tenantId, String deliveryId);

        void markReplayed(TenantId tenantId, String deliveryId);
    }

    public interface RetryPublisherPort {
        void publishRetry(RetryTopicPolicy.Route route, WebhookDelivery delivery);

        void publishDlq(WebhookDelivery delivery);
    }

    public interface WebhookHttpClientPort {
        DeliveryOutcome deliver(String targetUrl, String payloadJson, String signatureHeader, String correlationId);
    }
}
