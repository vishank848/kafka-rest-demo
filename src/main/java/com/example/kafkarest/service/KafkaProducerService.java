package com.example.kafkarest.service;

import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
public class KafkaProducerService {

    private final KafkaTemplate<String, String> kafkaTemplate;

    public KafkaProducerService(KafkaTemplate<String, String> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public void publish(String topic, String key, String message) {
        if (key == null || key.isBlank()) {
            kafkaTemplate.send(topic, message);
        } else {
            kafkaTemplate.send(topic, key, message);
        }
    }
}
