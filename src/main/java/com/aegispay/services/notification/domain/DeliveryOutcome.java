package com.aegispay.services.notification.domain;

public sealed interface DeliveryOutcome
        permits DeliveryOutcome.Delivered, DeliveryOutcome.RetryableFailure, DeliveryOutcome.PermanentFailure {
    record Delivered(int statusCode) implements DeliveryOutcome {}
    record RetryableFailure(String reason) implements DeliveryOutcome {}
    record PermanentFailure(String reason) implements DeliveryOutcome {}
}
