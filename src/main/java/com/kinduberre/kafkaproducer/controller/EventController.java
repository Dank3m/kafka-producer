package com.kinduberre.kafkaproducer.controller;

import com.kinduberre.kafkaproducer.service.KafkaMessagePublisher;
import com.kinduberre.dto.Customer;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/producer-app")
public class EventController {

    private final KafkaMessagePublisher publisher;

    public EventController(KafkaMessagePublisher publisher) {
        this.publisher = publisher;
    }

    @GetMapping("/publish/{message}")
    public ResponseEntity<?> publishMessage(@PathVariable String message) {
        try {
            for (int i = 0; i <= 10000; i++) {
                publisher.publish(message + "-" + i);
            }
        } catch (Exception e) {
            return ResponseEntity.status(500).body("Failed to publish message: " + e.getMessage());
        }
        return ResponseEntity.ok("Message published");
    }

    @PostMapping("/publish-event")
    public void sendEvents(@RequestBody Customer customer) {
        publisher.publishEvent(customer);
    }
}
