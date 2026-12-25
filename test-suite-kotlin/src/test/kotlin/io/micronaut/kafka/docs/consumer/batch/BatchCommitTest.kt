package io.micronaut.kafka.docs.consumer.batch

import io.micronaut.configuration.kafka.annotation.KafkaClient
import io.micronaut.configuration.kafka.annotation.KafkaPartition
import io.micronaut.configuration.kafka.annotation.Topic
import io.micronaut.context.annotation.Property
import io.micronaut.context.annotation.Requires
import io.micronaut.test.extensions.junit5.annotation.MicronautTest
import io.micronaut.test.support.TestPropertyProvider
import io.micronaut.testcontainers.kafka.Kafka
import org.apache.kafka.clients.admin.AdminClient
import org.apache.kafka.clients.admin.NewPartitions
import org.apache.kafka.clients.admin.NewTopic
import org.apache.kafka.common.errors.TopicExistsException
import org.awaitility.Awaitility.await
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import java.util.concurrent.ExecutionException
import java.util.concurrent.TimeUnit.SECONDS

private const val GROUP = "batch-commit-test"
private const val TOPIC = "all-the-books"
private const val LISTENERS = 3

/**
 * Runs the three listener methods that commit the offsets of a batch themselves. They share a
 * consumer group, so each one owns one of the three partitions.
 */
@MicronautTest
@Property(name = "spec.name", value = "BatchManualAckSpec")
@Property(name = "micronaut.application.name", value = GROUP)
@Property(name = "kafka.consumers.default.metadata.max.age.ms", value = "500")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class BatchCommitTest : TestPropertyProvider {

    override fun getProperties(): MutableMap<String, String> = Kafka.getProperties()

    @Test
    fun testEachListenerCommitsItsBatch(admin: AdminClient, client: PartitionedBookClient) {
        createPartitions(admin)
        await().atMost(60, SECONDS).ignoreExceptions().until { assignedListeners(admin) == LISTENERS }

        for (partition in 0 until LISTENERS) {
            client.send(partition, Book("The Stand"))
        }

        await().atMost(30, SECONDS).until { committedPartitions(admin) == LISTENERS }
    }

    private fun createPartitions(admin: AdminClient) {
        try {
            admin.createTopics(listOf(NewTopic(TOPIC, LISTENERS, 1.toShort()))).all().get()
        } catch (e: ExecutionException) {
            if (e.cause !is TopicExistsException) {
                throw e
            }
            // a listener has already created the topic
            admin.createPartitions(mapOf(TOPIC to NewPartitions.increaseTo(LISTENERS))).all().get()
        }
    }

    private fun assignedListeners(admin: AdminClient): Int =
        admin.describeConsumerGroups(listOf(GROUP)).all().get().getValue(GROUP).members()
            .count { it.assignment().topicPartitions().singleOrNull()?.topic() == TOPIC }

    private fun committedPartitions(admin: AdminClient): Int =
        admin.listConsumerGroupOffsets(GROUP).partitionsToOffsetAndMetadata().get()
            .count { (partition, offset) -> partition.topic() == TOPIC && offset.offset() > 0 }

    @Requires(property = "spec.name", value = "BatchManualAckSpec")
    @KafkaClient
    interface PartitionedBookClient {
        @Topic(TOPIC)
        fun send(@KafkaPartition partition: Int, book: Book)
    }
}
