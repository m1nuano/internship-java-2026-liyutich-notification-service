package com.demo.notification.messaging;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.amqp.core.BindingBuilder;
import org.springframework.amqp.core.Declarables;
import org.springframework.amqp.core.DirectExchange;
import org.springframework.amqp.core.Queue;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration(proxyBeanMethods = false)
public class StatusMessagingConfig {

    public static final String EXCHANGE = "travel.exchange";
    public static final String ROUTING_KEY = "status.updated";
    public static final String QUEUE = "travel.status.updated";

    @Bean
    NewTopic travelStatusTopic(
            @Value("${notification.kafka.topic}") String topic,
            @Value("${notification.kafka.partitions}") int partitions,
            @Value("${notification.kafka.replicas}") int replicas) {
        return TopicBuilder.name(topic).partitions(partitions).replicas(replicas).build();
    }

    @Bean
    Declarables travelStatusQueue() {
        DirectExchange exchange = new DirectExchange(EXCHANGE);
        Queue queue = new Queue(QUEUE);
        return new Declarables(exchange, queue, BindingBuilder.bind(queue).to(exchange).with(ROUTING_KEY));
    }
}
