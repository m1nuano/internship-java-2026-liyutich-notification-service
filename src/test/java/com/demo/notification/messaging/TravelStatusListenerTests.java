package com.demo.notification.messaging;

import com.demo.notification.document.Notification;
import com.demo.notification.repository.NotificationRepository;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.kafka.core.KafkaTemplate;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.mongodb.MongoDBContainer;
import org.testcontainers.rabbitmq.RabbitMQContainer;

import java.time.Duration;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@SpringBootTest(properties = "notification.kafka.topic=travel-status-test")
@Import(TravelStatusListenerTests.Containers.class)
class TravelStatusListenerTests {

    @Autowired private KafkaTemplate<String, String> kafkaTemplate;
    @Autowired private RabbitTemplate rabbitTemplate;
    @Autowired private NotificationRepository notificationRepository;
    @Value("${notification.kafka.topic}") private String topic;

    @Test
    void savesNotificationsFromKafkaAndRabbitMqInMongoDb() throws Exception {
        long requestId = 42L;
        String message = """
                {"travelRequestId":42,"oldStatus":"DRAFT","newStatus":"SUBMITTED"}
                """;

        kafkaTemplate.send(topic, Long.toString(requestId), message).get(10, TimeUnit.SECONDS);
        rabbitTemplate.convertAndSend("travel.exchange", "status.updated", message);

        await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> {
            var notifications = notificationRepository.findByTravelRequestIdOrderByNotificationSentAtDescIdDesc(requestId);
            assertThat(notifications).extracting(Notification::channel).containsExactlyInAnyOrder("KAFKA", "RABBITMQ");
            assertThat(notifications).allSatisfy(notification -> {
                assertThat(notification.oldStatus()).isEqualTo("DRAFT");
                assertThat(notification.newStatus()).isEqualTo("SUBMITTED");
                assertThat(notification.notificationSentAt()).isNotNull();
            });
        });
    }

    @Test
    void ignoresDuplicatesButKeepsDifferentEventsWithTheSameStatuses() throws Exception {
        long requestId = 43L;
        String first = """
                {"travelRequestId":43,"oldStatus":"DRAFT","newStatus":"SUBMITTED",
                 "eventId":"34eed72a-c76f-4302-83ff-96d326829a38"}
                """;
        String second = first.replace("34eed72a-c76f-4302-83ff-96d326829a38",
                "173ab64b-44fc-4ed8-b5a3-476553ef301c");

        for (String message : new String[]{first, first, second}) {
            kafkaTemplate.send(topic, Long.toString(requestId), message).get(10, TimeUnit.SECONDS);
            rabbitTemplate.convertAndSend("travel.exchange", "status.updated", message);
        }

        await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> {
            var notifications = notificationRepository.findByTravelRequestIdOrderByNotificationSentAtDescIdDesc(requestId);
            assertThat(notifications).extracting(Notification::id).containsExactlyInAnyOrder(
                    "KAFKA:event:34eed72a-c76f-4302-83ff-96d326829a38",
                    "KAFKA:event:173ab64b-44fc-4ed8-b5a3-476553ef301c",
                    "RABBITMQ:event:34eed72a-c76f-4302-83ff-96d326829a38",
                    "RABBITMQ:event:173ab64b-44fc-4ed8-b5a3-476553ef301c");
        });
    }

    @TestConfiguration(proxyBeanMethods = false)
    static class Containers {

        @Bean
        @ServiceConnection
        KafkaContainer kafkaContainer() {
            return new KafkaContainer("apache/kafka:4.2.0");
        }

        @Bean
        @ServiceConnection
        RabbitMQContainer rabbitMqContainer() {
            return new RabbitMQContainer("rabbitmq:4.2-alpine");
        }

        @Bean
        @ServiceConnection
        MongoDBContainer mongoContainer() {
            return new MongoDBContainer("mongo:8.0");
        }
    }
}
