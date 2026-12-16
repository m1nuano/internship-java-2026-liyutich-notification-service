package com.demo.notification.messaging;

import com.demo.notification.document.Notification;
import com.demo.notification.repository.NotificationRepository;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.RestClient;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.mongodb.MongoDBContainer;
import org.testcontainers.rabbitmq.RabbitMQContainer;

import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
        "notification.kafka.topic=travel-status-test",
        "notification.kafka.partitions=1",
        "notification.kafka.replicas=1",
        "notification.kafka.min-in-sync-replicas=1"
})
@Import(TravelStatusListenerTests.Containers.class)
class TravelStatusListenerTests {

    @LocalServerPort private int port;
    @Autowired private KafkaTemplate<String, String> kafkaTemplate;
    @Autowired private RabbitTemplate rabbitTemplate;
    @Autowired private NotificationRepository notificationRepository;
    @Value("${notification.kafka.topic}") private String topic;

    @Test
    void savesNotificationsFromKafkaAndRabbitMqInMongoDb() throws Exception {
        long requestId = 42L;
        String kafkaId = UUID.randomUUID().toString();
        String rabbitId = UUID.randomUUID().toString();
        String message = """
                {"travelRequestId":42,"oldStatus":"DRAFT","newStatus":"SUBMITTED","eventId":"%s"}
                """;

        kafkaTemplate.send(topic, Long.toString(requestId), message.formatted(kafkaId)).get(10, TimeUnit.SECONDS);
        rabbitTemplate.convertAndSend("travel.exchange", "status.updated", message.formatted(rabbitId));

        await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> {
            var notifications = notificationRepository.findByTravelRequestIdOrderByNotificationSentAtDescIdDesc(requestId);
            assertThat(notifications).extracting(Notification::id).containsExactlyInAnyOrder(kafkaId, rabbitId);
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
        String firstId = UUID.randomUUID().toString();
        String kafkaId = UUID.randomUUID().toString();
        String rabbitId = UUID.randomUUID().toString();
        String message = """
                {"travelRequestId":43,"oldStatus":"DRAFT","newStatus":"SUBMITTED","eventId":"%s"}
                """;
        String first = message.formatted(firstId);
        String kafkaEvent = message.formatted(kafkaId);
        String rabbitEvent = message.formatted(rabbitId);

        postNotification(first);
        postNotification(first);
        kafkaTemplate.send(topic, Long.toString(requestId), first).get(10, TimeUnit.SECONDS);
        rabbitTemplate.convertAndSend("travel.exchange", "status.updated", first);
        kafkaTemplate.send(topic, Long.toString(requestId), kafkaEvent).get(10, TimeUnit.SECONDS);
        rabbitTemplate.convertAndSend("travel.exchange", "status.updated", rabbitEvent);

        await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> {
            var notifications = notificationRepository.findByTravelRequestIdOrderByNotificationSentAtDescIdDesc(requestId);
            assertThat(notifications).extracting(Notification::id).containsExactlyInAnyOrder(firstId, kafkaId, rabbitId);
            assertThat(notifications).extracting(Notification::channel).containsExactlyInAnyOrder("REST", "KAFKA", "RABBITMQ");
        });
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "{\"travelRequestId\":45,\"oldStatus\":\"DRAFT\",\"newStatus\":\"SUBMITTED\"}",
            "{\"travelRequestId\":45,\"eventId\":\"a4d483e3-75ec-4d7a-89bb-65839af792e8\",\"newStatus\":\"SUBMITTED\"}",
            "{\"travelRequestId\":45,\"eventId\":\"a4d483e3-75ec-4d7a-89bb-65839af792e8\",\"oldStatus\":\"DRAFT\",\"newStatus\":\" \"}"
    })
    void rejectsNotificationWithMissingOrBlankFields(String message) {
        assertThatThrownBy(() -> postNotification(message))
                .isInstanceOf(HttpClientErrorException.BadRequest.class);
        assertThat(notificationRepository.findByTravelRequestIdOrderByNotificationSentAtDescIdDesc(45L)).isEmpty();
    }

    @Test
    void ignoresEventsAlreadyStoredWithChannelPrefix() {
        var existing = new Notification("KAFKA:event:a4d483e3-75ec-4d7a-89bb-65839af792e8", 44L,
                "DRAFT", "SUBMITTED", Instant.now(), "KAFKA");
        notificationRepository.insert(existing);

        postNotification("""
                {"travelRequestId":44,"oldStatus":"DRAFT","newStatus":"SUBMITTED",
                 "eventId":"a4d483e3-75ec-4d7a-89bb-65839af792e8"}
                """);

        assertThat(notificationRepository.findByTravelRequestIdOrderByNotificationSentAtDescIdDesc(44L))
                .extracting(Notification::id).containsExactly(existing.id());
    }

    private void postNotification(String message) {
        var response = RestClient.create("http://localhost:" + port).post()
                .uri("/api/notifications")
                .contentType(MediaType.APPLICATION_JSON)
                .body(message)
                .retrieve()
                .toBodilessEntity();
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.NO_CONTENT);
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
