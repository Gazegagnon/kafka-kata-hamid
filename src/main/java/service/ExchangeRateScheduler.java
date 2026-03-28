package com.learn.kafka.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
@Slf4j
public class ExchangeRateScheduler {

    private final ExchangeRateService exchangeRateService;

    @Value("${exchange.default.base}")
    private String defaultBase;

    @Scheduled(fixedRateString = "${exchange.scheduler.fixed-rate}")
    public void publishRatesAutomatically() {
        try {
            String payload = exchangeRateService.publishLatestRates(defaultBase);
            log.info("Publication automatique réussie pour la devise {} : {}", defaultBase, payload);
        } catch (JsonProcessingException e) {
            log.error("Erreur lors de la publication automatique des taux de change", e);
        } catch (Exception e) {
            log.error("Erreur inattendue dans le scheduler de publication des taux", e);
        }
    }
}