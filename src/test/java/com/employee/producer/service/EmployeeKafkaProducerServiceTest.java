package com.employee.producer.service;

import com.employee.producer.model.Employee;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import static org.mockito.ArgumentMatchers.*;

@ExtendWith(MockitoExtension.class)
class EmployeeKafkaProducerServiceTest {

    @Mock
    private KafkaTemplate<String, String> kafkaTemplate;

    private ObjectMapper objectMapper;

    private EmployeeKafkaProducerService producerService;

    private Employee employee;

    private static final String TOPIC = "employee_create_event";

    private static final String BATCH_ID = "batch-001";

    @BeforeEach
    void setUp() {

        objectMapper = new ObjectMapper();

        producerService = new EmployeeKafkaProducerService(
                kafkaTemplate,
                objectMapper,
                TOPIC
        );

        employee = objectMapper.readValue("""
                {
                    "employeeId": 101,
                    "name": "Rahul",
                    "age": 30,
                    "department": "IT",
                    "designation": "Developer",
                    "salary": 85000
                }
                """, Employee.class);
    }

    @Test
    void shouldPublishEmployeeSuccessfully() {

        CompletableFuture<SendResult<String, String>> future =
                CompletableFuture.completedFuture(null);

        when(kafkaTemplate.send(
                eq(TOPIC), eq("101"), anyString()
        )).thenReturn(future);

        var result = producerService.publish(employee, BATCH_ID);

        assertSame(future, result);
        assertTrue(result.isDone());
        assertFalse(result.isCompletedExceptionally());

        verify(kafkaTemplate, times(1))
                .send(eq(TOPIC), eq("101"), anyString());
    }

    @Test
    void shouldUseCorrectTopicAndEmployeeIdAsKey() {

        when(kafkaTemplate.send(
                anyString(), anyString(), anyString()
        )).thenReturn(CompletableFuture.completedFuture(null));

        producerService.publish(employee, BATCH_ID);

        verify(kafkaTemplate)
                .send(eq(TOPIC), eq("101"), anyString());
    }

    @Test
    void shouldSerializeEmployeeEventCorrectly() {

        ArgumentCaptor<String> payloadCaptor =
                ArgumentCaptor.forClass(String.class);

        when(kafkaTemplate.send(
                anyString(), anyString(), anyString()
        )).thenReturn(CompletableFuture.completedFuture(null));

        producerService.publish(employee, BATCH_ID);

        verify(kafkaTemplate).send(
                eq(TOPIC),
                eq("101"),
                payloadCaptor.capture()
        );

        JsonNode payload =
                objectMapper.readTree(payloadCaptor.getValue());

        assertEquals(
                "EMPLOYEE_CREATED-101",
                payload.get("eventId").asText()
        );

        assertEquals(
                BATCH_ID,
                payload.get("batchId").asText()
        );

        assertEquals(
                "EMPLOYEE_CREATED",
                payload.get("eventType").asText()
        );

        JsonNode employeeNode = payload.get("employee");

        assertNotNull(employeeNode);

        assertEquals(
                101L,
                employeeNode.get("employeeId").asLong()
        );

        assertEquals(
                "Rahul",
                employeeNode.get("name").asText()
        );
    }

    @Test
    void shouldRejectNullEmployeeId() {

        Employee invalidEmployee = mock(Employee.class);

        when(invalidEmployee.employeeId()).thenReturn(null);

        NullPointerException exception = assertThrows(
                NullPointerException.class,
                () -> producerService.publish(
                        invalidEmployee, BATCH_ID
                )
        );

        assertEquals(
                "Employee ID is required",
                exception.getMessage()
        );

        verifyNoInteractions(kafkaTemplate);
    }

    @Test
    void shouldPropagateAsynchronousKafkaFailure() {

        RuntimeException kafkaException =
                new RuntimeException("Kafka broker unavailable");

        CompletableFuture<SendResult<String, String>> failedFuture =
                CompletableFuture.failedFuture(kafkaException);

        when(kafkaTemplate.send(
                eq(TOPIC), eq("101"), anyString()
        )).thenReturn(failedFuture);

        var result = producerService.publish(employee, BATCH_ID);

        assertSame(failedFuture, result);
        assertTrue(result.isCompletedExceptionally());

        CompletionException exception = assertThrows(
                CompletionException.class,
                result::join
        );

        assertSame(kafkaException, exception.getCause());
    }

    @Test
    void shouldPropagateSynchronousKafkaFailure() {

        RuntimeException kafkaException =
                new RuntimeException("Kafka publishing failed");

        when(kafkaTemplate.send(
                eq(TOPIC), eq("101"), anyString()
        )).thenThrow(kafkaException);

        RuntimeException exception = assertThrows(
                RuntimeException.class,
                () -> producerService.publish(employee, BATCH_ID)
        );

        assertSame(kafkaException, exception);
    }
}