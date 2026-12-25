package io.micronaut.kafka.docs.consumer.batch

import io.micronaut.configuration.kafka.annotation.KafkaClient
import io.micronaut.configuration.kafka.annotation.KafkaPartition
import io.micronaut.configuration.kafka.annotation.Topic
import io.micronaut.context.annotation.Property
import io.micronaut.context.annotation.Requires
import io.micronaut.test.extensions.spock.annotation.MicronautTest
import io.micronaut.test.support.TestPropertyProvider
import io.micronaut.testcontainers.kafka.Kafka
import jakarta.inject.Inject
import org.apache.kafka.clients.admin.AdminClient
import org.apache.kafka.clients.admin.NewPartitions
import org.apache.kafka.clients.admin.NewTopic
import org.apache.kafka.clients.admin.OffsetSpec
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.errors.TopicExistsException
import spock.lang.Specification
import spock.util.concurrent.PollingConditions

import java.util.concurrent.ExecutionException

/**
 * Runs the three listener methods that commit the offsets of a batch themselves. They share a
 * consumer group, so each one owns one of the three partitions.
 */
@MicronautTest
@Property(name = 'spec.name', value = 'BatchManualAckSpec')
@Property(name = 'micronaut.application.name', value = BatchCommitSpec.GROUP)
@Property(name = 'kafka.consumers.default.metadata.max.age.ms', value = '500')
class BatchCommitSpec extends Specification implements TestPropertyProvider {

    static final String GROUP = 'batch-commit-test'
    static final String TOPIC = 'all-the-books'
    static final int LISTENERS = 3

    @Inject
    AdminClient admin

    @Inject
    PartitionedBookClient client

    @Override
    Map<String, String> getProperties() {
        Kafka.getProperties()
    }

    void "each listener commits its batch"() {
        given:
        def conditions = new PollingConditions(timeout: 60)
        createPartitions()

        expect:
        conditions.eventually {
            assert assignedListeners() == LISTENERS
        }

        when:
        LISTENERS.times { client.send(it, new Book(title: 'The Stand')) }
        def sent = sentOffsets()

        then:
        conditions.eventually {
            assert committedOffsets() == sent
        }
    }

    private void createPartitions() {
        try {
            admin.createTopics([new NewTopic(TOPIC, LISTENERS, (short) 1)]).all().get()
        } catch (ExecutionException e) {
            if (!(e.cause instanceof TopicExistsException)) {
                throw e
            }
            // a listener has already created the topic
            if (admin.describeTopics([TOPIC]).allTopicNames().get()[TOPIC].partitions().size() < LISTENERS) {
                admin.createPartitions([(TOPIC): NewPartitions.increaseTo(LISTENERS)]).all().get()
            }
        }
    }

    private int assignedListeners() {
        admin.describeConsumerGroups([GROUP]).all().get()[GROUP].members()
            .count { it.assignment().topicPartitions()*.topic() == [TOPIC] }
    }

    private Map<TopicPartition, Long> sentOffsets() {
        def latest = (0..<LISTENERS).collectEntries { [new TopicPartition(TOPIC, it), OffsetSpec.latest()] }
        admin.listOffsets(latest).all().get().collectEntries { partition, info -> [partition, info.offset()] }
    }

    private Map<TopicPartition, Long> committedOffsets() {
        admin.listConsumerGroupOffsets(GROUP).partitionsToOffsetAndMetadata().get()
            .findAll { partition, offset -> partition.topic() == TOPIC }
            .collectEntries { partition, offset -> [partition, offset.offset()] }
    }

    @Requires(property = 'spec.name', value = 'BatchManualAckSpec')
    @KafkaClient
    static interface PartitionedBookClient {
        @Topic('all-the-books')
        void send(@KafkaPartition int partition, Book book)
    }
}
