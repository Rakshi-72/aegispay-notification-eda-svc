package com.aegispay.services.notification.adapters.out.mongo;

import com.aegispay.sdk.core.TenantId;
import com.aegispay.sdk.messaging.InboxDeduplicator;
import com.aegispay.sdk.persistence.mongo.MongoMigrationRunner.MigrationStep;
import com.aegispay.sdk.persistence.mongo.TenantScopedCollection;
import com.aegispay.sdk.persistence.mongo.TenantScopedDatabase;
import com.aegispay.services.notification.application.NotificationPorts.WebhookSecretsPort;
import com.aegispay.services.notification.application.NotificationPorts.WebhookStorePort;
import com.aegispay.services.notification.application.NotificationPorts.WebhookSubscriptionPort;
import com.aegispay.services.notification.domain.WebhookDelivery;
import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.IndexOptions;
import com.mongodb.client.model.Indexes;
import com.mongodb.client.model.ReplaceOptions;
import com.mongodb.client.model.Updates;
import com.mongodb.client.model.ValidationLevel;
import io.quarkus.runtime.StartupEvent;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Observes;
import jakarta.inject.Inject;
import java.time.Clock;
import java.time.Instant;
import java.util.Date;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.bson.Document;
import org.eclipse.microprofile.config.inject.ConfigProperty;

@ApplicationScoped
public class NotificationMongoAdapter
        implements WebhookStorePort, WebhookSubscriptionPort, WebhookSecretsPort {

    private static final String INBOX_COLLECTION = "inbox_events";
    private static final String DELIVERIES_COLLECTION = "webhook_deliveries";
    private static final String LOCKS_COLLECTION = "distributed_locks";

    private final MongoClient mongoClient;
    private final String databaseName;
    private final boolean autoMigrate;
    private final String activeSecret;
    private final String previousSecret;
    private final String defaultTargetUrl;

    @Inject
    public NotificationMongoAdapter(
            MongoClient mongoClient,
            @ConfigProperty(name = "quarkus.mongodb.database", defaultValue = "webhooks_db") String databaseName,
            @ConfigProperty(name = "aegis.mongodb.auto-migrate", defaultValue = "true") boolean autoMigrate,
            @ConfigProperty(name = "aegis.webhook.active-secret") String activeSecret,
            @ConfigProperty(name = "aegis.webhook.previous-secret", defaultValue = "") String previousSecret,
            @ConfigProperty(name = "aegis.webhook.default-target-url") String defaultTargetUrl) {
        this.mongoClient = mongoClient;
        this.databaseName = databaseName;
        this.autoMigrate = autoMigrate;
        this.activeSecret = activeSecret;
        this.previousSecret = previousSecret;
        this.defaultTargetUrl = defaultTargetUrl;
    }

    void onStart(@Observes StartupEvent event) {
        if (autoMigrate) {
            scopedDb().migrationRunner(LOCKS_COLLECTION, Clock.systemUTC()).applyPending(
                    "notification-" + UUID.randomUUID(),
                    List.of(new MigrationStep(1, "init-webhooks-inbox-and-deliveries", this::migrateV1)));
        }
    }

    private void migrateV1(MongoDatabase mongoDatabase) {
        TenantScopedDatabase scopedDatabase = new TenantScopedDatabase(mongoDatabase);
        Document inboxSchema = new Document("$jsonSchema", new Document("bsonType", "object")
                .append("required", List.of("consumerName", "eventId", "tenantId")));
        scopedDatabase.createCollectionIfAbsent(INBOX_COLLECTION, inboxSchema, ValidationLevel.MODERATE);
        scopedDatabase.createIndex(INBOX_COLLECTION, Indexes.ascending("consumerName", "eventId"), new IndexOptions().unique(true));

        Document deliverySchema = new Document("$jsonSchema", new Document("bsonType", "object")
                .append("required", List.of("tenantId", "deliveryId", "status", "targetUrl")));
        scopedDatabase.createCollectionIfAbsent(DELIVERIES_COLLECTION, deliverySchema, ValidationLevel.MODERATE);
        scopedDatabase.createIndex(DELIVERIES_COLLECTION, Indexes.ascending("tenantId", "deliveryId"), new IndexOptions().unique(true));
        scopedDatabase.createIndex(
                DELIVERIES_COLLECTION,
                Indexes.ascending("createdAt"),
                new IndexOptions().expireAfter(90L, TimeUnit.DAYS));
    }

    @Override
    public boolean tryMarkEventProcessed(String consumerName, String eventId, TenantId tenantId) {
        try (ClientSession session = mongoClient.startSession()) {
            return InboxDeduplicator.from(mongoClient.getDatabase(databaseName), INBOX_COLLECTION, Clock.systemUTC())
                    .tryClaim(session, consumerName, eventId, tenantId.value());
        }
    }

    @Override
    public void recordDelivered(WebhookDelivery delivery, int statusCode) {
        upsertDelivery(delivery, "DELIVERED", statusCode, null);
    }

    @Override
    public void saveDeadLetter(WebhookDelivery delivery, String reason) {
        upsertDelivery(delivery, "DEAD_LETTER", null, reason);
    }

    @Override
    public Optional<WebhookDelivery> findDeadLetter(TenantId tenantId, String deliveryId) {
        Document deliveryDocument = deliveries()
                .find(Filters.and(Filters.eq("deliveryId", deliveryId), Filters.eq("status", "DEAD_LETTER")))
                .first();
        if (deliveryDocument == null) {
            return Optional.empty();
        }
        return Optional.of(new WebhookDelivery(
                deliveryDocument.getString("deliveryId"),
                tenantId,
                deliveryDocument.getString("correlationId"),
                deliveryDocument.getString("sourceEventId"),
                deliveryDocument.getString("sourceEventType"),
                deliveryDocument.getString("targetUrl"),
                deliveryDocument.getString("payloadJson"),
                deliveryDocument.getInteger("attempt", 1),
                deliveryDocument.getString("lastError")));
    }

    @Override
    public void markReplayed(TenantId tenantId, String deliveryId) {
        try (ClientSession session = mongoClient.startSession()) {
            deliveries().updateOne(
                    session,
                    Filters.eq("deliveryId", deliveryId),
                    Updates.combine(
                            Updates.set("status", "REPLAYING"),
                            Updates.set("updatedAt", Date.from(Instant.now()))));
        }
    }

    @Override
    public Optional<String> resolveTargetUrl(TenantId tenantId) {
        return Optional.ofNullable(defaultTargetUrl).filter(targetUrl -> !targetUrl.isBlank());
    }

    @Override
    public String activeSecret(TenantId tenantId) {
        return activeSecret;
    }

    @Override
    public String previousSecret(TenantId tenantId) {
        return previousSecret;
    }

    private void upsertDelivery(WebhookDelivery delivery, String status, Integer statusCode, String lastError) {
        Document deliveryDocument = new Document()
                .append("tenantId", delivery.tenantId().value())
                .append("deliveryId", delivery.deliveryId())
                .append("correlationId", delivery.correlationId())
                .append("sourceEventId", delivery.sourceEventId())
                .append("sourceEventType", delivery.sourceEventType())
                .append("targetUrl", delivery.targetUrl())
                .append("payloadJson", delivery.payloadJson())
                .append("attempt", delivery.attempt())
                .append("status", status)
                .append("lastHttpStatus", statusCode)
                .append("lastError", lastError)
                .append("createdAt", Date.from(Instant.now()))
                .append("updatedAt", Date.from(Instant.now()));
        try (ClientSession session = mongoClient.startSession()) {
            deliveries().replaceOne(
                    session,
                    Filters.eq("deliveryId", delivery.deliveryId()),
                    deliveryDocument,
                    new ReplaceOptions().upsert(true));
        }
    }

    private TenantScopedDatabase scopedDb() {
        return new TenantScopedDatabase(mongoClient.getDatabase(databaseName));
    }

    private TenantScopedCollection<Document> deliveries() {
        return scopedDb().collection(DELIVERIES_COLLECTION);
    }
}
