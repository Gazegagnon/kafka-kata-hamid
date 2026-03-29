package com.learn.kafka.consumer;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.learn.kafka.document.ExchangeRateDocument;
import com.learn.kafka.repository.ExchangeRateRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.UUID;

@Component
@Slf4j
@RequiredArgsConstructor
public class MessageConsumer {

    private final ObjectMapper objectMapper;
    private final ExchangeRateRepository exchangeRateRepository;

    @KafkaListener(topics = "${exchange.topic.name}", groupId = "${spring.kafka.consumer.group-id}")
    public void listen(String message) {
        try {
            ExchangeRateDocument document = objectMapper.readValue(message, ExchangeRateDocument.class);
            document.setId(UUID.randomUUID().toString());
            document.setCreatedAt(Instant.now());

            exchangeRateRepository.save(document);

            log.info("Message reçu depuis Kafka et sauvegardé dans Elasticsearch : {}", document.getId());
        } catch (Exception e) {
            log.error("Erreur lors du traitement du message Kafka vers Elasticsearch", e);
        }
    }
}