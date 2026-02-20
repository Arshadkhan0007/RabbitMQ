package com.example.service;

import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import com.example.dto.UserDto;

@Service
@Slf4j
public class ProducerService {

    private final String exchange;
    private final String routingKey;
    private final RabbitTemplate rabbitTemplate;

    public ProducerService(
            @Value("${spring.rabbitmq.exchange-name}") String exchange,
            @Value("${spring.rabbitmq.routing-key}") String routingKey, RabbitTemplate rabbitTemplate) {
        this.exchange = exchange;
        this.routingKey = routingKey;
        this.rabbitTemplate = rabbitTemplate;
    }

    public void sendMessage(UserDto user) {
        log.info("Json message sent -> {}", user.toString());
        rabbitTemplate.convertAndSend(exchange, routingKey, user);
    }

}
