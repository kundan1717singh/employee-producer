package com.employee.producer.controller;

import com.employee.producer.service.EmployeeIngestionService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.http.HttpStatus;

import java.io.IOException;
import java.nio.file.Path;
import java.util.UUID;
import java.util.concurrent.CompletionException;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import static org.mockito.ArgumentMatchers.*;

@ExtendWith(MockitoExtension.class)
class EmployeeIngestionControllerTest {

    @Mock
    private EmployeeIngestionService ingestionService;

    private EmployeeIngestionController controller;

    private static final String FILE_PATH =
            "data/employees.ndjson";

    @BeforeEach
    void setUp() {

        controller = new EmployeeIngestionController(
                ingestionService,
                FILE_PATH
        );
    }

    @Test
    void shouldReturnHttp200OnSuccessfulIngestion()
            throws IOException {

        var response = controller.ingest();

        assertEquals(
                HttpStatus.OK,
                response.getStatusCode()
        );
    }

    @Test
    void shouldReturnCorrectResponseBody()
            throws IOException {

        var response = controller.ingest();

        var body = response.getBody();

        assertNotNull(body);

        assertEquals("COMPLETED", body.get("status"));

        assertEquals(
                "Employee events published successfully",
                body.get("message")
        );

        assertNotNull(body.get("batchId"));

        assertEquals(3, body.size());
    }

    @Test
    void shouldGenerateValidBatchId()
            throws IOException {

        var response = controller.ingest();

        assertNotNull(response.getBody());

        String batchId = response.getBody().get("batchId");

        assertNotNull(batchId);

        assertDoesNotThrow(
                () -> UUID.fromString(batchId)
        );
    }

    @Test
    void shouldGenerateUniqueBatchIdForEveryRequest()
            throws IOException {

        var response1 = controller.ingest();
        var response2 = controller.ingest();

        assertNotNull(response1.getBody());
        assertNotNull(response2.getBody());

        String batchId1 =
                response1.getBody().get("batchId");

        String batchId2 =
                response2.getBody().get("batchId");

        assertNotNull(batchId1);
        assertNotNull(batchId2);

        assertNotEquals(batchId1, batchId2);

        verify(ingestionService, times(2))
                .ingest(eq(Path.of(FILE_PATH)), anyString());
    }

    @Test
    void shouldPassCorrectFilePathAndBatchIdToService()
            throws IOException {

        ArgumentCaptor<String> batchIdCaptor =
                ArgumentCaptor.forClass(String.class);

        var response = controller.ingest();

        verify(ingestionService, times(1))
                .ingest(
                        eq(Path.of(FILE_PATH)),
                        batchIdCaptor.capture()
                );

        assertNotNull(response.getBody());

        assertEquals(
                response.getBody().get("batchId"),
                batchIdCaptor.getValue()
        );

        verifyNoMoreInteractions(ingestionService);
    }

    @Test
    void shouldPropagateIOException()
            throws IOException {

        IOException expectedException =
                new IOException("Unable to read employee file");

        doThrow(expectedException)
                .when(ingestionService)
                .ingest(any(Path.class), anyString());

        IOException actualException = assertThrows(
                IOException.class,
                controller::ingest
        );

        assertSame(expectedException, actualException);
    }

    @Test
    void shouldPropagateKafkaPublishingFailure()
            throws IOException {

        CompletionException expectedException =
                new CompletionException(
                        new RuntimeException("Kafka unavailable")
                );

        doThrow(expectedException)
                .when(ingestionService)
                .ingest(any(Path.class), anyString());

        CompletionException actualException = assertThrows(
                CompletionException.class,
                controller::ingest
        );

        assertSame(expectedException, actualException);
    }
}