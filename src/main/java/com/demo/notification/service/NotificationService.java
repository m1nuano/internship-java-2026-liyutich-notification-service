package com.demo.notification.service;

import com.demo.notification.document.Notification;
import com.demo.notification.dto.NotificationRequest;
import com.demo.notification.dto.NotificationResponse;
import com.demo.notification.repository.NotificationRepository;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.List;

@Service
public class NotificationService {

    private final NotificationRepository notificationRepository;

    public NotificationService(NotificationRepository notificationRepository) {
        this.notificationRepository = notificationRepository;
    }

    public void recordRestNotification(NotificationRequest request) {
        recordNotification(request, "REST", null);
    }

    public void recordNotification(NotificationRequest request, String channel, String deliveryId) {
        String id = notificationId(request, channel, deliveryId);
        Notification notification = new Notification(id, request.travelRequestId(), request.oldStatus(),
                request.newStatus(), Instant.now(), channel);
        try {
            notificationRepository.insert(notification);
        } catch (DuplicateKeyException exception) {
            if (id == null) {
                throw exception;
            }
        }
    }

    private String notificationId(NotificationRequest request, String channel, String deliveryId) {
        if (request.eventId() != null) {
            return channel + ":event:" + request.eventId();
        }
        if (deliveryId != null && !deliveryId.isBlank()) {
            return channel + ":delivery:" + deliveryId;
        }
        return null;
    }

    public List<NotificationResponse> findByTravelRequestId(Long travelRequestId) {
        return notificationRepository.findByTravelRequestIdOrderByNotificationSentAtDescIdDesc(travelRequestId)
                .stream()
                .map(notification -> new NotificationResponse(notification.travelRequestId(), notification.oldStatus(),
                        notification.newStatus(), notification.notificationSentAt(), notification.channel()))
                .toList();
    }
}
