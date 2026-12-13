package com.employee.producer.service;

import com.employee.producer.model.Employee;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.support.SendResult;

import java.io.IOException;
import java.nio.file.Path;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import static org.mockito.ArgumentMatchers.*;

@ExtendWith(MockitoExtension.class)
class EmployeeIngestionServiceTest {

    @Mock
    private EmployeeFileReaderService fileReader;

    @Mock
    private EmployeeKafkaProducerService producer;

    private EmployeeIngestionService ingestionService;

    private Employee employee1;
    private Employee employee2;

    private static final Path FILE_PATH =
            Path.of("employees.ndjson");

    private static final String BATCH_ID = "batch-001";

    @BeforeEach
    void setUp() {

        ingestionService = new EmployeeIngestionService(
                fileReader,
                producer
        );

        employee1 = mock(Employee.class);
        employee2 = mock(Employee.class);
    }

    @Test
    void shouldIngestSingleEmployee() throws IOException {

        doAnswer(invocation -> {

            Consumer<Employee> consumer =
                    invocation.getArgument(1);

            consumer.accept(employee1);

            return null;

        }).when(fileReader).readEmployees(
                eq(FILE_PATH), any()
        );

        when(producer.publish(employee1, BATCH_ID))
                .thenReturn(
                        CompletableFuture.completedFuture(null)
                );

        ingestionService.ingest(FILE_PATH, BATCH_ID);

        verify(fileReader)
                .readEmployees(eq(FILE_PATH), any());

        verify(producer)
                .publish(employee1, BATCH_ID);
    }

    @Test
    void shouldIngestMultipleEmployees() throws IOException {

        doAnswer(invocation -> {

            Consumer<Employee> consumer =
                    invocation.getArgument(1);

            consumer.accept(employee1);
            consumer.accept(employee2);

            return null;

        }).when(fileReader).readEmployees(
                eq(FILE_PATH), any()
        );

        when(producer.publish(
                any(Employee.class), eq(BATCH_ID)
        )).thenReturn(
                CompletableFuture.completedFuture(null)
        );

        ingestionService.ingest(FILE_PATH, BATCH_ID);

        verify(producer).publish(employee1, BATCH_ID);
        verify(producer).publish(employee2, BATCH_ID);

        verifyNoMoreInteractions(producer);
    }

    @Test
    void shouldHandleEmptyFile() throws IOException {

        ingestionService.ingest(FILE_PATH, BATCH_ID);

        verify(fileReader)
                .readEmployees(eq(FILE_PATH), any());

        verifyNoInteractions(producer);
    }

    @Test
    void shouldPropagateFileReadingException()
            throws IOException {

        IOException expectedException =
                new IOException("Unable to read file");

        doThrow(expectedException)
                .when(fileReader)
                .readEmployees(eq(FILE_PATH), any());

        IOException actualException = assertThrows(
                IOException.class,
                () -> ingestionService.ingest(
                        FILE_PATH, BATCH_ID
                )
        );

        assertSame(expectedException, actualException);

        verifyNoInteractions(producer);
    }

    @Test
    void shouldPropagateAsynchronousKafkaFailure()
            throws IOException {

        doAnswer(invocation -> {

            Consumer<Employee> consumer =
                    invocation.getArgument(1);

            consumer.accept(employee1);

            return null;

        }).when(fileReader).readEmployees(
                eq(FILE_PATH), any()
        );

        RuntimeException kafkaException =
                new RuntimeException("Kafka publishing failed");

        when(producer.publish(employee1, BATCH_ID))
                .thenReturn(
                        CompletableFuture.failedFuture(
                                kafkaException
                        )
                );

        CompletionException exception = assertThrows(
                CompletionException.class,
                () -> ingestionService.ingest(
                        FILE_PATH, BATCH_ID
                )
        );

        assertSame(kafkaException, exception.getCause());
    }

    @Test
    void shouldPropagateSynchronousKafkaFailure()
            throws IOException {

        doAnswer(invocation -> {

            Consumer<Employee> consumer =
                    invocation.getArgument(1);

            consumer.accept(employee1);

            return null;

        }).when(fileReader).readEmployees(
                eq(FILE_PATH), any()
        );

        RuntimeException kafkaException =
                new RuntimeException("Kafka unavailable");

        when(producer.publish(employee1, BATCH_ID))
                .thenThrow(kafkaException);

        RuntimeException exception = assertThrows(
                RuntimeException.class,
                () -> ingestionService.ingest(
                        FILE_PATH, BATCH_ID
                )
        );

        assertSame(kafkaException, exception);
    }

    @Test
    void shouldProcessMoreThanMaxPendingRecords()
            throws IOException {

        int totalRecords = 2500;

        doAnswer(invocation -> {

            Consumer<Employee> consumer =
                    invocation.getArgument(1);

            for (int i = 0; i < totalRecords; i++) {
                consumer.accept(employee1);
            }

            return null;

        }).when(fileReader).readEmployees(
                eq(FILE_PATH), any()
        );

        when(producer.publish(employee1, BATCH_ID))
                .thenReturn(
                        CompletableFuture.completedFuture(null)
                );

        ingestionService.ingest(FILE_PATH, BATCH_ID);

        verify(producer, times(totalRecords))
                .publish(employee1, BATCH_ID);
    }

    @Test
    void shouldWaitForPendingKafkaFuture()
            throws Exception {

        CompletableFuture<SendResult<String, String>>
                pendingFuture = new CompletableFuture<>();

        CountDownLatch recordPublished =
                new CountDownLatch(1);

        when(producer.publish(employee1, BATCH_ID))
                .thenReturn(pendingFuture);

        doAnswer(invocation -> {

            Consumer<Employee> consumer =
                    invocation.getArgument(1);

            consumer.accept(employee1);

            recordPublished.countDown();

            return null;

        }).when(fileReader).readEmployees(
                eq(FILE_PATH), any()
        );

        CompletableFuture<Void> ingestionFuture =
                CompletableFuture.runAsync(() -> {
                    try {
                        ingestionService.ingest(
                                FILE_PATH, BATCH_ID
                        );
                    } catch (IOException e) {
                        throw new CompletionException(e);
                    }
                });

        try {

            assertTrue(
                    recordPublished.await(
                            5, TimeUnit.SECONDS
                    )
            );

            assertFalse(ingestionFuture.isDone());

            pendingFuture.complete(null);

            ingestionFuture.get(5, TimeUnit.SECONDS);

            assertTrue(ingestionFuture.isDone());

        } finally {
            pendingFuture.complete(null);
        }
    }
}