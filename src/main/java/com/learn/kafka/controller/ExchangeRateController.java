package com.learn.kafka.controller;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.learn.kafka.dto.ExchangeRateResponse;
import com.learn.kafka.service.ExchangeRateService;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/rates")
@RequiredArgsConstructor
public class ExchangeRateController {

    private final ExchangeRateService exchangeRateService;

    @GetMapping("/latest")
    public ResponseEntity<ExchangeRateResponse> getLatestRates(
            @RequestParam(defaultValue = "USD") String base) {

        ExchangeRateResponse response = exchangeRateService.getLatestRates(base);
        return ResponseEntity.ok(response);
    }

    @PostMapping("/publish")
    public ResponseEntity<String> publishLatestRates(
            @RequestParam(defaultValue = "USD") String base) throws JsonProcessingException {

        String payload = exchangeRateService.publishLatestRates(base);
        return ResponseEntity.ok(payload);
    }
}