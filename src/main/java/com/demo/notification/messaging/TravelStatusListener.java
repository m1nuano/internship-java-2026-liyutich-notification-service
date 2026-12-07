package com.demo.notification.messaging;

import com.demo.notification.dto.NotificationRequest;
import com.demo.notification.service.NotificationService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.amqp.core.Message;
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

    @KafkaListener(topics = "${notification.kafka.topic}")
    public void receiveFromKafka(ConsumerRecord<String, String> record) {
        String deliveryId = record.topic() + ":" + record.partition() + ":" + record.offset();
        notificationService.recordNotification(objectMapper.readValue(record.value(), NotificationRequest.class),
                "KAFKA", deliveryId);
    }

    @RabbitListener(queues = StatusMessagingConfig.QUEUE)
    public void receiveFromRabbitMq(Message message) {
        notificationService.recordNotification(objectMapper.readValue(message.getBody(), NotificationRequest.class),
                "RABBITMQ", message.getMessageProperties().getMessageId());
    }
}
