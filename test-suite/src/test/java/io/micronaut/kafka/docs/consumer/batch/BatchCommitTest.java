package io.micronaut.kafka.docs.consumer.batch;

import io.micronaut.configuration.kafka.annotation.KafkaClient;
import io.micronaut.configuration.kafka.annotation.KafkaPartition;
import io.micronaut.configuration.kafka.annotation.Topic;
import io.micronaut.context.annotation.Property;
import io.micronaut.context.annotation.Requires;
import io.micronaut.test.extensions.junit5.annotation.MicronautTest;
import io.micronaut.test.support.TestPropertyProvider;
import io.micronaut.testcontainers.kafka.Kafka;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewPartitions;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.TopicExistsException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.awaitility.Awaitility.await;

/**
 * Runs the three listener methods that commit the offsets of a batch themselves. They share a
 * consumer group, so each one owns one of the three partitions.
 */
@MicronautTest
@Property(name = "spec.name", value = "BatchManualAckSpec")
@Property(name = "micronaut.application.name", value = BatchCommitTest.GROUP)
@Property(name = "kafka.consumers.default.metadata.max.age.ms", value = "500")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class BatchCommitTest implements TestPropertyProvider {

    static final String GROUP = "batch-commit-test";
    private static final String TOPIC = "all-the-books";
    private static final int LISTENERS = 3;

    @Override
    public Map<String, String> getProperties() {
        return Kafka.getProperties();
    }

    @Test
    void testEachListenerCommitsItsBatch(AdminClient admin, PartitionedBookClient client) throws Exception {
        createPartitions(admin);
        await().atMost(60, SECONDS).ignoreExceptions().until(() -> assignedListeners(admin) == LISTENERS);

        for (int partition = 0; partition < LISTENERS; partition++) {
            client.send(partition, new Book("The Stand"));
        }

        Map<TopicPartition, Long> sent = sentOffsets(admin);
        await().atMost(30, SECONDS).until(() -> sent.equals(committedOffsets(admin)));
    }

    private static void createPartitions(AdminClient admin) throws Exception {
        try {
            admin.createTopics(List.of(new NewTopic(TOPIC, LISTENERS, (short) 1))).all().get();
        } catch (ExecutionException e) {
            if (!(e.getCause() instanceof TopicExistsException)) {
                throw e;
            }
            // a listener has already created the topic
            if (admin.describeTopics(List.of(TOPIC)).allTopicNames().get().get(TOPIC).partitions().size() < LISTENERS) {
                admin.createPartitions(Map.of(TOPIC, NewPartitions.increaseTo(LISTENERS))).all().get();
            }
        }
    }

    private static long assignedListeners(AdminClient admin) throws Exception {
        return admin.describeConsumerGroups(List.of(GROUP)).all().get().get(GROUP).members().stream()
            .filter(member -> member.assignment().topicPartitions().size() == 1)
            .filter(member -> member.assignment().topicPartitions().iterator().next().topic().equals(TOPIC))
            .count();
    }

    private static Map<TopicPartition, Long> sentOffsets(AdminClient admin) throws Exception {
        Map<TopicPartition, OffsetSpec> latest = IntStream.range(0, LISTENERS).boxed()
            .collect(Collectors.toMap(partition -> new TopicPartition(TOPIC, partition), partition -> OffsetSpec.latest()));
        return admin.listOffsets(latest).all().get().entrySet().stream()
            .collect(Collectors.toMap(Map.Entry::getKey, entry -> entry.getValue().offset()));
    }

    private static Map<TopicPartition, Long> committedOffsets(AdminClient admin) throws Exception {
        return admin.listConsumerGroupOffsets(GROUP).partitionsToOffsetAndMetadata().get().entrySet().stream()
            .filter(entry -> entry.getKey().topic().equals(TOPIC))
            .collect(Collectors.toMap(Map.Entry::getKey, entry -> entry.getValue().offset()));
    }

    @Requires(property = "spec.name", value = "BatchManualAckSpec")
    @KafkaClient
    interface PartitionedBookClient {
        @Topic(TOPIC)
        void send(@KafkaPartition int partition, Book book);
    }
}
