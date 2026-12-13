package com.employee.producer.service;

import org.springframework.stereotype.Service;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;

@Service
public class EmployeeIngestionService {

    private static final int MAX_PENDING = 1000;

    private final EmployeeFileReaderService fileReader;
    private final EmployeeKafkaProducerService producer;

    public EmployeeIngestionService(
            EmployeeFileReaderService fileReader,
            EmployeeKafkaProducerService producer) {
        this.fileReader = fileReader;
        this.producer = producer;
    }

    public void ingest(Path filePath, String batchId)
            throws IOException {

        List<CompletableFuture<?>> pending =
                new ArrayList<>(MAX_PENDING);

        try {
            fileReader.readEmployees(filePath, employee -> {

                pending.add(producer.publish(employee, batchId));

                if (pending.size() >= MAX_PENDING) {
                    awaitCompletion(pending);
                }
            });
        } finally {
            awaitCompletion(pending);
        }
    }

    private void awaitCompletion(
            List<CompletableFuture<?>> pending) {

        try {
            CompletableFuture.allOf(
                    pending.toArray(CompletableFuture[]::new)
            ).join();
        } finally {
            pending.clear();
        }
    }
}