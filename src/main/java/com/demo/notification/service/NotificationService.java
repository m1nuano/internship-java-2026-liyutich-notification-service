package com.demo.notification.service;

import com.demo.notification.document.Notification;
import com.demo.notification.dto.NotificationRequest;
import com.demo.notification.dto.NotificationResponse;
import com.demo.notification.repository.NotificationRepository;
import jakarta.validation.Valid;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.stereotype.Service;
import org.springframework.validation.annotation.Validated;

import java.time.Instant;
import java.util.List;

@Service
@Validated
public class NotificationService {

    private static final Logger log = LoggerFactory.getLogger(NotificationService.class);

    private final NotificationRepository notificationRepository;

    public NotificationService(NotificationRepository notificationRepository) {
        this.notificationRepository = notificationRepository;
    }

    public void recordNotification(@Valid NotificationRequest request, String channel) {
        String id = request.eventId().toString();
        if (hasLegacyNotification(id)) {
            log.debug("Ignoring previously stored notification {}", id);
            return;
        }

        Notification notification = new Notification(id, request.travelRequestId(), request.oldStatus(),
                request.newStatus(), Instant.now(), channel);
        try {
            notificationRepository.insert(notification);
        } catch (DuplicateKeyException exception) {
            log.debug("Ignoring duplicate notification {} from {}", id, channel);
        }
    }

    private boolean hasLegacyNotification(String eventId) {
        // Older documents used the channel as part of the MongoDB identifier.
        return notificationRepository.existsByIdIn(List.of(
                "REST:event:" + eventId, "KAFKA:event:" + eventId, "RABBITMQ:event:" + eventId));
    }

    public List<NotificationResponse> findByTravelRequestId(Long travelRequestId) {
        return notificationRepository.findByTravelRequestIdOrderByNotificationSentAtDescIdDesc(travelRequestId)
                .stream()
                .map(notification -> new NotificationResponse(notification.travelRequestId(), notification.oldStatus(),
                        notification.newStatus(), notification.notificationSentAt(), notification.channel()))
                .toList();
    }
}
