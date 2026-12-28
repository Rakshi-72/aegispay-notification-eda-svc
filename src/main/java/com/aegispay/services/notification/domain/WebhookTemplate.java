package com.aegispay.services.notification.domain;

import java.util.Map;
import java.util.Objects;

public record WebhookTemplate(String eventType, String title, String bodyTemplate) {
    public WebhookTemplate {
        if (eventType == null || eventType.isBlank()) {
            throw new IllegalArgumentException("eventType must not be blank");
        }
        Objects.requireNonNull(bodyTemplate, "bodyTemplate must not be null");
    }

    public String render(Map<String, String> variables) {
        String rendered = bodyTemplate;
        for (Map.Entry<String, String> entry : variables.entrySet()) {
            rendered = rendered.replace("{{" + entry.getKey() + "}}", escapeJson(entry.getValue()));
        }
        return rendered;
    }

    private static String escapeJson(String value) {
        if (value == null) {
            return "";
        }
        return value.replace("\\", "\\\\")
                .replace("\"", "\\\"")
                .replace("\n", "\\n")
                .replace("\r", "\\r");
    }
}
