package com.demo.notification.messaging;

import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.config.TopicConfig;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration(proxyBeanMethods = false)
public class KafkaConfig {

    @Bean
    NewTopic travelStatusTopic(
            @Value("${notification.kafka.topic}") String topic,
            @Value("${notification.kafka.partitions}") int partitions,
            @Value("${notification.kafka.replicas}") int replicas,
            @Value("${notification.kafka.min-in-sync-replicas}") int minInSyncReplicas) {
        return TopicBuilder.name(topic)
                .partitions(partitions)
                .replicas(replicas)
                .config(TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG, String.valueOf(minInSyncReplicas))
                .build();
    }
}
