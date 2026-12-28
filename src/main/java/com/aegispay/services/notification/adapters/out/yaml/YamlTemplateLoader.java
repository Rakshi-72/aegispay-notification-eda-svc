package com.aegispay.services.notification.adapters.out.yaml;

import com.aegispay.services.notification.application.NotificationPorts.TemplateCatalogPort;
import com.aegispay.services.notification.domain.WebhookTemplate;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import jakarta.enterprise.context.ApplicationScoped;
import java.io.IOException;
import java.io.InputStream;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;

@ApplicationScoped
public class YamlTemplateLoader implements TemplateCatalogPort {
    private static final String DEFAULT_RESOURCE = "webhook-templates/default-templates.yaml";
    private final Map<String, WebhookTemplate> templates;

    private record YamlCatalog(int version, List<YamlTemplate> templates) {}

    private record YamlTemplate(String eventType, String title, String bodyTemplate) {}

    public YamlTemplateLoader() {
        this.templates = loadDefault();
    }

    @Override
    public Optional<WebhookTemplate> findByEventType(String eventType) {
        return Optional.ofNullable(templates.get(eventType));
    }

    static Map<String, WebhookTemplate> loadDefault() {
        ObjectMapper mapper = new ObjectMapper(new YAMLFactory());
        try (InputStream inputStream = Thread.currentThread().getContextClassLoader().getResourceAsStream(DEFAULT_RESOURCE)) {
            if (inputStream == null) {
                throw new IllegalStateException("Missing webhook templates: " + DEFAULT_RESOURCE);
            }
            YamlCatalog catalog = mapper.readValue(inputStream, YamlCatalog.class);
            return catalog.templates().stream()
                    .map(yamlTemplate -> new WebhookTemplate(
                            yamlTemplate.eventType(), yamlTemplate.title(), yamlTemplate.bodyTemplate()))
                    .collect(Collectors.toUnmodifiableMap(WebhookTemplate::eventType, template -> template));
        } catch (IOException ioException) {
            throw new IllegalStateException("Failed to load webhook templates", ioException);
        }
    }
}
