package com.datasync.kafka;

import org.apache.kafka.clients.admin.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.util.Collections;
import java.util.Set;
import java.util.concurrent.TimeUnit;

@Service
public class KafkaAdminService {

    private static final Logger log = LoggerFactory.getLogger(KafkaAdminService.class);

    @Value("${datasync.kafka.bootstrap-servers}")
    private String bootstrapServers;

    public void createTopic(String topicName, int partitions, int replicas) {
        try (var admin = Admin.create(Collections.singletonMap(
                "bootstrap.servers", bootstrapServers))) {
            Set<String> existing = admin.listTopics().names().get(10, TimeUnit.SECONDS);
            if (existing.contains(topicName)) {
                log.warn("Topic {} already exists, skipping creation", topicName);
                return;
            }

            NewTopic newTopic = new NewTopic(topicName, partitions, (short) replicas);
            admin.createTopics(Collections.singletonList(newTopic)).all().get(10, TimeUnit.SECONDS);
            log.info("Created Kafka topic: {} with {} partitions, {} replicas", topicName, partitions, replicas);
        } catch (Exception e) {
            throw new RuntimeException("Failed to create Kafka topic: " + topicName, e);
        }
    }

    public boolean topicExists(String topicName) {
        try (var admin = Admin.create(Collections.singletonMap(
                "bootstrap.servers", bootstrapServers))) {
            return admin.listTopics().names().get(10, TimeUnit.SECONDS).contains(topicName);
        } catch (Exception e) {
            throw new RuntimeException("Failed to check Kafka topic: " + topicName, e);
        }
    }

    public void deleteTopic(String topicName) {
        try (var admin = Admin.create(Collections.singletonMap(
                "bootstrap.servers", bootstrapServers))) {
            admin.deleteTopics(Collections.singletonList(topicName)).all().get(10, TimeUnit.SECONDS);
            log.info("Deleted Kafka topic: {}", topicName);
        } catch (Exception e) {
            throw new RuntimeException("Failed to delete Kafka topic: " + topicName, e);
        }
    }
}
