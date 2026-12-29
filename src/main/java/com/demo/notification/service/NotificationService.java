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
        Notification notification = new Notification(id, request.travelRequestId(), request.oldStatus(),
                request.newStatus(), Instant.now(), channel);
        try {
            notificationRepository.insert(notification);
        } catch (DuplicateKeyException exception) {
            log.warn("Ignoring duplicate notification {} from {}", id, channel);
        }
    }

    public List<NotificationResponse> findByTravelRequestId(Long travelRequestId) {
        return notificationRepository.findByTravelRequestIdOrderByNotificationSentAtDescIdDesc(travelRequestId)
                .stream()
                .map(notification -> new NotificationResponse(notification.travelRequestId(), notification.oldStatus(),
                        notification.newStatus(), notification.notificationSentAt(), notification.channel()))
                .toList();
    }
}
