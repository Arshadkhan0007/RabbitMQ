package com.example.configuration;

import org.springframework.amqp.core.*;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.support.converter.Jackson2JsonMessageConverter;
import org.springframework.amqp.support.converter.MessageConverter;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class RabbitMQConfiguration {
    private final String queueName;
    private final String retryQueueName;
    private final String dlqName;
    private final String exchangeName;
    private final String retryExchangeName;
    private final String dlqExchangeName;
    private final String routingKey;
    private final String dlqRoutingKey;

    public RabbitMQConfiguration(
            @Value("${spring.rabbitmq.queue-name}") String queueName,
            @Value("${spring.rabbitmq.retry-queue-name}") String retryQueueName,
            @Value("${spring.rabbitmq.dlq_name}") String dlqName,
            @Value("${spring.rabbitmq.exchange-name}")String exchangeName,
            @Value("${spring.rabbitmq.retry-exchange-name}") String retryExchangeName,
            @Value("${spring.rabbitmq.dlq-exchange-name}")String dlqExchangeName,
            @Value("${spring.rabbitmq.routing-key}")String routingKey,
            @Value("${spring.rabbitmq.dlq-routing-key}")String dlqRoutingKey) {
        this.queueName = queueName;
        this.retryQueueName = retryQueueName;
        this.dlqName = dlqName;
        this.exchangeName = exchangeName;
        this.retryExchangeName = retryExchangeName;
        this.dlqExchangeName = dlqExchangeName;
        this.routingKey = routingKey;
        this.dlqRoutingKey = dlqRoutingKey;
    }

    // --- QUEUES ---
    @Bean
    public Queue mainQueue() {
        return QueueBuilder.durable(queueName)
                .withArgument("x-dead-letter-exchange", retryExchangeName)
                .withArgument("x-dead-letter-routing-key", retryQueueName)
                .build();
    }

    @Bean
    public Queue retryQueue() {
        return QueueBuilder.durable(retryQueueName)
                .withArgument("x-message-ttl", 10000) // retry after 10 sec
                .withArgument("x-dead-letter-exchange", exchangeName)
                .withArgument("x-dead-letter-routing-key", routingKey)
                .build();
    }

    @Bean
    public Queue dlqQueue() {
        return QueueBuilder.durable(dlqName).build();
    }

    // --- EXCHANGES ---
    @Bean
    public TopicExchange mainExchange() {
        return new TopicExchange(exchangeName);
    }

    @Bean
    public TopicExchange retryExchange() {
        return new TopicExchange(retryExchangeName);
    }

    @Bean
    public TopicExchange dlqExchange() {
        return new TopicExchange(dlqExchangeName);
    }

    // --- BINDINGS ---
    @Bean
    Binding mainBinding() {
        return BindingBuilder.bind(mainQueue())
                .to(mainExchange())
                .with(routingKey);
    }

    @Bean
    Binding retryBinding() {
        return BindingBuilder.bind(retryQueue())
                .to(retryExchange())
                .with(retryQueueName);
    }

    @Bean
    Binding dlqBinding() {
        return BindingBuilder.bind(dlqQueue())
                .to(dlqExchange())
                .with(dlqRoutingKey);
    }

    @Bean
    public MessageConverter messageConverter() {
        return new Jackson2JsonMessageConverter();
    }

    @Bean
    public AmqpTemplate amqpTemplate(ConnectionFactory connectionFactory) {
        RabbitTemplate rabbitTemplate = new RabbitTemplate(connectionFactory);
        rabbitTemplate.setMessageConverter(messageConverter());
        return rabbitTemplate;
    }

}
