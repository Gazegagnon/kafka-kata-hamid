package com.learn.kafka;

import com.learn.kafka.producer.MessageProducer;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
@RequiredArgsConstructor
public class ProducerController {

    private final MessageProducer messageProducer;

    @Value("${exchange.topic.name}")
    private String topicName;

    @PostMapping("/producer")
    public ResponseEntity<String> sendMessage(@RequestParam("content") String content) {
        messageProducer.sendMessage(topicName, content);
        return ResponseEntity.ok(content);
    }
}