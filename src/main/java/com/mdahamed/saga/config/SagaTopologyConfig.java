package com.mdahamed.saga.config;

import com.mdahamed.saga.event.SagaTopics;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;

/**
 * Declares every topic in the choreography topology up front via
 * KafkaAdmin, rather than relying on Kafka broker auto-create. This avoids
 * the class of "wiring looks fine in code but nothing happens live" bugs
 * that come from a consumer group joining a topic auto-created with
 * unexpected partition counts, or a producer creating a topic slightly
 * before/after a consumer's initial metadata fetch.
 *
 * Single partition per topic keeps per-saga event ordering trivially
 * correct without relying on key-based partition assignment; the
 * choreography's per-saga throughput needs are modest for this prototype.
 */
@Configuration
public class SagaTopologyConfig {

    @Bean
    public KafkaAdmin.NewTopics sagaTopics() {
        NewTopic[] topics = java.util.Arrays.stream(SagaTopics.ALL)
                .map(name -> TopicBuilder.name(name).partitions(3).replicas(1).build())
                .toArray(NewTopic[]::new);
        return new KafkaAdmin.NewTopics(topics);
    }
}
