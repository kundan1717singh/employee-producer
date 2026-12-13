package com.employee.producer.service;

import com.employee.producer.model.Employee;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.core.JacksonException;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class EmployeeFileReaderServiceTest {

    @TempDir
    Path tempDir;

    private EmployeeFileReaderService fileReaderService;

    private static final String EMPLOYEE_1 = """
            {"employeeId":101,"name":"Rahul","age":30,"department":"IT","designation":"Developer","salary":85000}
            """.strip();

    private static final String EMPLOYEE_2 = """
            {"employeeId":102,"name":"Priya","age":28,"department":"HR","designation":"Manager","salary":95000}
            """.strip();

    @BeforeEach
    void setUp() {
        fileReaderService =
                new EmployeeFileReaderService(new ObjectMapper());
    }

    @Test
    void shouldReadSingleEmployee() throws IOException {

        Path file = tempDir.resolve("employees.ndjson");

        Files.writeString(file, EMPLOYEE_1);

        List<Employee> employees = new ArrayList<>();

        fileReaderService.readEmployees(file, employees::add);

        assertEquals(1, employees.size());
        assertEquals(101L, employees.getFirst().employeeId());
        assertEquals("Rahul", employees.getFirst().name());
    }

    @Test
    void shouldReadMultipleEmployees() throws IOException {

        Path file = tempDir.resolve("employees.ndjson");

        Files.writeString(file, EMPLOYEE_1 + "\n" + EMPLOYEE_2);

        List<Employee> employees = new ArrayList<>();

        fileReaderService.readEmployees(file, employees::add);

        assertEquals(2, employees.size());
        assertEquals(101L, employees.get(0).employeeId());
        assertEquals(102L, employees.get(1).employeeId());
    }

    @Test
    void shouldHandleEmptyFile() throws IOException {

        Path file = tempDir.resolve("empty.ndjson");

        Files.createFile(file);

        List<Employee> employees = new ArrayList<>();

        fileReaderService.readEmployees(file, employees::add);

        assertTrue(employees.isEmpty());
    }

    @Test
    void shouldSkipBlankLines() throws IOException {

        Path file = tempDir.resolve("employees.ndjson");

        Files.writeString(
                file,
                "\n" + EMPLOYEE_1 + "\n\n   \n" + EMPLOYEE_2 + "\n"
        );

        List<Employee> employees = new ArrayList<>();

        fileReaderService.readEmployees(file, employees::add);

        assertEquals(2, employees.size());
    }

    @Test
    void shouldThrowExceptionForMalformedJson() throws IOException {

        Path file = tempDir.resolve("invalid.ndjson");

        Files.writeString(file, "{invalid-json}");

        List<Employee> employees = new ArrayList<>();

        assertThrows(
                JacksonException.class,
                () -> fileReaderService.readEmployees(
                        file, employees::add
                )
        );

        assertTrue(employees.isEmpty());
    }

    @Test
    void shouldThrowExceptionWhenFileDoesNotExist() {

        Path file = tempDir.resolve("missing.ndjson");

        List<Employee> employees = new ArrayList<>();

        assertThrows(
                IOException.class,
                () -> fileReaderService.readEmployees(
                        file, employees::add
                )
        );

        assertTrue(employees.isEmpty());
    }
}