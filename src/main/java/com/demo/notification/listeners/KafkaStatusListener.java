package com.demo.notification.listeners;

import com.demo.notification.dto.NotificationRequest;
import com.demo.notification.service.NotificationService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

@Component
public class KafkaStatusListener {

    private static final Logger log = LoggerFactory.getLogger(KafkaStatusListener.class);

    private final NotificationService notificationService;
    private final ObjectMapper objectMapper;

    public KafkaStatusListener(NotificationService notificationService, ObjectMapper objectMapper) {
        this.notificationService = notificationService;
        this.objectMapper = objectMapper;
    }

    @KafkaListener(topics = "${notification.kafka.topic}")
    public void receive(String message) {
        NotificationRequest request = objectMapper.readValue(message, NotificationRequest.class);
        log.info("Received Kafka event {} for travel request {}", request.eventId(), request.travelRequestId());
        notificationService.recordNotification(request, "KAFKA");
    }
}
