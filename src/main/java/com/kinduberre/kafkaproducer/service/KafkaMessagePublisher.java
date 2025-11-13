package com.kinduberre.kafkaproducer.service;

import com.kinduberre.dto.Customer;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.concurrent.CompletableFuture;

@Service
public class KafkaMessagePublisher {

    private final KafkaTemplate<String, Object> template;

    public KafkaMessagePublisher(KafkaTemplate<String, Object> template) {
        this.template = template;
    }

    public void publish(String message) {
        CompletableFuture<SendResult<String, Object>> future = template.send("kindu-topic-1", message);
        future.whenComplete((result, ex) -> {
            if (ex != null) {
                System.err.println("Failed to send message: " + ex.getMessage());
            } else {
                System.out.println("Message sent successfully: Offset[" + result.getRecordMetadata().offset()+"] Message[" + message + "]");
            }
        });
    }

    public void publishEvent(Customer customer) {
        try{
        CompletableFuture<SendResult<String, Object>> future = template.send("kindu-topic-2", customer);
        future.whenComplete((result, ex) -> {
            if (ex != null) {
                System.err.println("Failed to send event: " + ex.getMessage());
            } else {
                System.out.println("Event sent successfully: Offset[" + result.getRecordMetadata().offset()+"] Event[" + customer + "]");
            }
        });
    } catch(Exception e){
        System.err.println("Exception in publishEvent: " + e.getMessage());
    }
}}
