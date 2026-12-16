package com.demo.notification.listeners;

import com.demo.notification.dto.NotificationRequest;
import com.demo.notification.service.NotificationService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

@Component
public class RabbitStatusListener {

    private static final Logger log = LoggerFactory.getLogger(RabbitStatusListener.class);

    private final NotificationService notificationService;
    private final ObjectMapper objectMapper;

    public RabbitStatusListener(NotificationService notificationService, ObjectMapper objectMapper) {
        this.notificationService = notificationService;
        this.objectMapper = objectMapper;
    }

    @RabbitListener(queues = "${notification.rabbit.queue}")
    public void receive(String message) {
        NotificationRequest request = objectMapper.readValue(message, NotificationRequest.class);
        log.info("Received RabbitMQ event {} for travel request {}", request.eventId(), request.travelRequestId());
        notificationService.recordNotification(request, "RABBITMQ");
    }
}
