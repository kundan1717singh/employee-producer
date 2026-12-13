package com.employee.producer.monitoring;

import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.HealthIndicator;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.stereotype.Component;
import org.apache.kafka.clients.admin.AdminClient;

import java.util.concurrent.TimeUnit;

@Component
public class KafkaHealthIndicator implements HealthIndicator {

    private final KafkaAdmin kafkaAdmin;

    public KafkaHealthIndicator(KafkaAdmin kafkaAdmin) {
        this.kafkaAdmin = kafkaAdmin;
    }

    @Override
    public Health health() {

        try (AdminClient adminClient = AdminClient.create(
                kafkaAdmin.getConfigurationProperties())) {

            var cluster = adminClient.describeCluster();

            var nodes = cluster.nodes()
                    .get(3, TimeUnit.SECONDS);

            return Health.up()
                    .withDetail("brokers", nodes.size())
                    .build();

        } catch (Exception exception) {

            if (exception instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }

            return Health.down(exception).build();
        }
    }
}