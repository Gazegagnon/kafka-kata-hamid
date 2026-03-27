package com.learn.kafka.consumer;

import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
@Slf4j
public class MessageConsumer {

    @Value("${exchange.topic.name}")
    private String topicName;

    @KafkaListener(topics = "${exchange.topic.name}", groupId = "${spring.kafka.consumer.group-id}")
    public void listen(String message) {
        log.info("Message reçu depuis le topic {} : {}", topicName, message);
    }
}