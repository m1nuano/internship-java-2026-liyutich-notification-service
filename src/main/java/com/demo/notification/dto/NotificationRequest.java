package com.demo.notification.dto;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;

import java.util.UUID;

public record NotificationRequest(
        @NotNull @Positive Long travelRequestId,
        @NotBlank String oldStatus,
        @NotBlank String newStatus,
        @NotNull UUID eventId
) {
}
