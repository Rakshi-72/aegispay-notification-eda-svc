package com.aegispay.services.notification.adapters.out.http;

import com.aegispay.sdk.context.ContextHeaders;
import com.aegispay.sdk.security.WebhookSignature;
import com.aegispay.services.notification.application.NotificationPorts.WebhookHttpClientPort;
import com.aegispay.services.notification.domain.DeliveryOutcome;
import io.quarkus.tls.TlsConfiguration;
import io.quarkus.tls.TlsConfigurationRegistry;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Optional;
import javax.net.ssl.SSLContext;

/**
 * Outbound webhook HTTP adapter using Java 25 HttpClient, optional Quarkus TLS Registry mTLS bucket
 * ({@code webhook-outbound}), dual-secret HMAC signature header, and bounded timeouts.
 */
@ApplicationScoped
public class SignedWebhookHttpAdapter implements WebhookHttpClientPort {
    private static final Duration TIMEOUT = Duration.ofSeconds(5);
    private final HttpClient httpClient;

    @Inject
    public SignedWebhookHttpAdapter(TlsConfigurationRegistry tlsRegistry) {
        HttpClient.Builder builder = HttpClient.newBuilder().connectTimeout(TIMEOUT);
        Optional<TlsConfiguration> tlsConfiguration = tlsRegistry.get("webhook-outbound");
        if (tlsConfiguration.isPresent()) {
            try {
                SSLContext sslContext = tlsConfiguration.get().createSSLContext();
                builder.sslContext(sslContext);
            } catch (Exception tlsException) {
                throw new IllegalStateException("Failed to configure outbound webhook mTLS context", tlsException);
            }
        }
        this.httpClient = builder.build();
    }

    @Override
    public DeliveryOutcome deliver(
            String targetUrl,
            String payloadJson,
            String signatureHeader,
            String correlationId) {
        HttpRequest request = HttpRequest.newBuilder(URI.create(targetUrl))
                .timeout(TIMEOUT)
                .header("Content-Type", "application/json")
                .header(WebhookSignature.HEADER_NAME, signatureHeader)
                .header(ContextHeaders.CORRELATION_ID, correlationId == null ? "" : correlationId)
                .POST(HttpRequest.BodyPublishers.ofString(payloadJson))
                .build();
        try {
            HttpResponse<Void> httpResponse = httpClient.send(request, HttpResponse.BodyHandlers.discarding());
            int statusCode = httpResponse.statusCode();
            if (statusCode >= 200 && statusCode < 300) {
                return new DeliveryOutcome.Delivered(statusCode);
            }
            if (statusCode == 408 || statusCode == 429 || statusCode >= 500) {
                return new DeliveryOutcome.RetryableFailure("HTTP " + statusCode);
            }
            return new DeliveryOutcome.PermanentFailure("HTTP " + statusCode);
        } catch (IOException ioException) {
            return new DeliveryOutcome.RetryableFailure("I/O error: " + ioException.getMessage());
        } catch (InterruptedException interruptedException) {
            Thread.currentThread().interrupt();
            return new DeliveryOutcome.RetryableFailure("Interrupted");
        }
    }
}
