package com.employee.producer.service;

import com.employee.producer.model.Employee;
import com.employee.producer.model.EmployeeCreateEvent;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;
import tools.jackson.databind.ObjectMapper;

import java.time.Instant;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;

@Service
public class EmployeeKafkaProducerService {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;
    private final String topic;

    public EmployeeKafkaProducerService(
            KafkaTemplate<String, String> kafkaTemplate,
            ObjectMapper objectMapper,
            @Value("${app.kafka.topic}") String topic) {

        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;
        this.topic = topic;
    }

    public CompletableFuture<SendResult<String, String>> publish(
            Employee employee, String batchId) {

        String key = Objects.requireNonNull(
                employee.employeeId(), "Employee ID is required"
        ).toString();

        EmployeeCreateEvent event = new EmployeeCreateEvent(
                "EMPLOYEE_CREATED-" + key,
                batchId,
                "EMPLOYEE_CREATED",
                Instant.now(),
                employee
        );

        String payload = objectMapper.writeValueAsString(event);

        return kafkaTemplate.send(topic, key, payload);
    }
}