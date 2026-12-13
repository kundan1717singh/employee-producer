package com.employee.producer.config;

import io.swagger.v3.oas.models.OpenAPI;
import io.swagger.v3.oas.models.info.Info;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class OpenApiConfig {

    @Bean
    public OpenAPI employeeProducerOpenAPI() {

        return new OpenAPI()
                .info(new Info()
                        .title("Employee Producer API")
                        .description(
                                "Employee ingestion and Kafka event publishing"
                        )
                        .version("1.0.0"));
    }
}