package com.learn.kafka.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.learn.kafka.dto.ExchangeRateResponse;
import com.learn.kafka.producer.MessageProducer;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestTemplate;

@Service
@RequiredArgsConstructor
public class ExchangeRateService {

    private final MessageProducer messageProducer;
    private final ObjectMapper objectMapper;

    @Value("${exchange.api.url}")
    private String exchangeApiUrl;

    @Value("${exchange.topic.name}")
    private String topicName;

    @Value("${exchange.default.base}")
    private String defaultBase;

    public ExchangeRateResponse getLatestRates(String base) {
        String resolvedBase = (base == null || base.isBlank()) ? defaultBase : base.toUpperCase();
        String url = exchangeApiUrl + "/" + resolvedBase;

        RestTemplate restTemplate = new RestTemplate();
        return restTemplate.getForObject(url, ExchangeRateResponse.class);
    }

    public String publishLatestRates(String base) throws JsonProcessingException {
        ExchangeRateResponse response = getLatestRates(base);
        String payload = objectMapper.writeValueAsString(response);
        messageProducer.sendMessage(topicName, payload);
        return payload;
    }
}