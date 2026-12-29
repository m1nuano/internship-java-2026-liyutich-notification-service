package com.demo.notification.messaging;

import org.springframework.amqp.core.BindingBuilder;
import org.springframework.amqp.core.Declarables;
import org.springframework.amqp.core.DirectExchange;
import org.springframework.amqp.core.Queue;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration(proxyBeanMethods = false)
public class RabbitConfig {

    @Bean
    Declarables travelStatusQueue(
            @Value("${notification.rabbit.exchange}") String exchangeName,
            @Value("${notification.rabbit.queue}") String queueName,
            @Value("${notification.rabbit.routing-key}") String routingKey) {
        DirectExchange exchange = new DirectExchange(exchangeName);
        Queue queue = new Queue(queueName);
        return new Declarables(exchange, queue, BindingBuilder.bind(queue).to(exchange).with(routingKey));
    }
}
