package com.example.service;

import com.example.dto.UserDto;
import com.rabbitmq.client.Channel;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.util.List;
import java.util.Map;

@Slf4j
@Service
public class ConsumerService {

    private final RabbitTemplate rabbitTemplate;
    private final String dlqExchange;
    private final String dlqRoutingKey;

    public ConsumerService(RabbitTemplate rabbitTemplate,
                           @Value("${spring.rabbitmq.dlq-exchange-name}") String dlqExchange,
                           @Value("${spring.rabbitmq.dlq-routing-key}") String dlqRoutingKey) {
        this.rabbitTemplate = rabbitTemplate;
        this.dlqExchange = dlqExchange;
        this.dlqRoutingKey = dlqRoutingKey;
    }

    @RabbitListener(queues = {"${spring.rabbitmq.queue-name}"})
    public void consumer(UserDto userDto, Message message, Channel channel) throws IOException {
        try {
            log.info("Received message: {}", userDto.toString());
            // Simulating failure
            if (userDto.getUserId() == 1010) {
                throw new RuntimeException("Invalid user Id");
            }
            // Success acknowledgement
            channel.basicAck(message.getMessageProperties().getDeliveryTag(), false);
        } catch (Exception e) {
            int retryCount = getRetryCount(message);
            log.error("Retry count = {}", retryCount);
            if(retryCount >= 3) {
                log.error("Sending to DLQ");

                // Manual NACK (More control)
                rabbitTemplate.convertAndSend(dlqExchange, dlqRoutingKey, userDto, msg -> {
                    msg.getMessageProperties().getHeaders().put("x-exception-message", e.getMessage());
                    msg.getMessageProperties().getHeaders().put("x-original-exchange", message.getMessageProperties().getReceivedExchange());
                    return msg;
                });
                // reject → goes to DLQ
                channel.basicAck(message.getMessageProperties().getDeliveryTag(), false);

                // Automatic NACK
                // channel.basicNack(message.getMessageProperties().getDeliveryTag(), false, false);
            } else {
                log.warn("Sending to Retry Queue");
                // reject → goes to retry queue
                channel.basicReject(message.getMessageProperties().getDeliveryTag(), false);
            }
        }

    }

    private int getRetryCount(Message message) {

        List<Map<String, Object>> xDeath =
                (List<Map<String, Object>>) message.getMessageProperties()
                        .getHeaders()
                        .get("x-death");

        if (xDeath == null) return 0;

        Long count = (Long) xDeath.get(0).get("count");
        return count.intValue();
    }

}
