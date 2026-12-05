package com.demo.notification.messaging;

import com.demo.notification.dto.NotificationRequest;
import com.demo.notification.service.NotificationService;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

@Component
public class TravelStatusListener {

    private final NotificationService notificationService;
    private final ObjectMapper objectMapper;

    public TravelStatusListener(NotificationService notificationService, ObjectMapper objectMapper) {
        this.notificationService = notificationService;
        this.objectMapper = objectMapper;
    }

    @KafkaListener(topics = StatusMessagingConfig.TOPIC)
    public void receiveFromKafka(String message) {
        notificationService.recordNotification(objectMapper.readValue(message, NotificationRequest.class), "KAFKA");
    }

    @RabbitListener(queues = StatusMessagingConfig.QUEUE)
    public void receiveFromRabbitMq(String message) {
        notificationService.recordNotification(objectMapper.readValue(message, NotificationRequest.class), "RABBITMQ");
    }
}
