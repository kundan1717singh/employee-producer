package com.employee.producer.service;

import com.employee.producer.model.Employee;
import org.springframework.stereotype.Service;
import tools.jackson.databind.ObjectMapper;

import java.io.BufferedReader;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.function.Consumer;

@Service
public class EmployeeFileReaderService {

    private final ObjectMapper objectMapper;

    public EmployeeFileReaderService(ObjectMapper objectMapper) {
        this.objectMapper = objectMapper;
    }

    public void readEmployees(
            Path filePath,
            Consumer<Employee> employeeConsumer
    ) throws IOException {

        try (BufferedReader reader = Files.newBufferedReader(filePath)) {

            String line;

            while ((line = reader.readLine()) != null) {

                if (line.isBlank()) {
                    continue;
                }

                Employee employee =
                        objectMapper.readValue(line, Employee.class);

                employeeConsumer.accept(employee);
            }
        }
    }
}