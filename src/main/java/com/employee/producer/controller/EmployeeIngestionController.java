package com.employee.producer.controller;

import com.employee.producer.service.EmployeeIngestionService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Map;
import java.util.UUID;

@RestController
@RequestMapping("/api/v1/employees")
@Tag(name = "Employee Ingestion")
public class EmployeeIngestionController {

    private final EmployeeIngestionService ingestionService;
    private final Path filePath;

    public EmployeeIngestionController(
            EmployeeIngestionService ingestionService,
            @Value("${app.ingestion.file-path}") String filePath) {

        this.ingestionService = ingestionService;
        this.filePath = Path.of(filePath);
    }

    @PostMapping("/ingest")
    @Operation(summary = "Ingest employee records into Kafka")
    public ResponseEntity<Map<String, String>> ingest()
            throws IOException {

        String batchId = UUID.randomUUID().toString();

        ingestionService.ingest(filePath, batchId);

        return ResponseEntity.ok(Map.of(
                "batchId", batchId,
                "status", "COMPLETED",
                "message", "Employee events published successfully"
        ));
    }
}