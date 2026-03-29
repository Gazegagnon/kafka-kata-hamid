package com.learn.kafka.repository;

import com.learn.kafka.document.ExchangeRateDocument;
import org.springframework.data.elasticsearch.repository.ElasticsearchRepository;

public interface ExchangeRateRepository
        extends ElasticsearchRepository<ExchangeRateDocument, String> {
}