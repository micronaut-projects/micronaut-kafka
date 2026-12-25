package io.micronaut.kafka.docs.producer.config

import io.micronaut.configuration.kafka.DefaultProducerFactory
import io.micronaut.configuration.kafka.ProducerFactory
import io.micronaut.configuration.kafka.TransactionalProducerRegistry
import io.micronaut.context.ApplicationContext
import io.micronaut.context.annotation.Replaces
import io.micronaut.context.annotation.Requires
import io.micronaut.core.type.Argument
import jakarta.inject.Singleton
import org.apache.kafka.clients.producer.MockProducer
import org.apache.kafka.clients.producer.Producer
import org.apache.kafka.common.KafkaException
import org.apache.kafka.common.errors.InterruptException
import org.apache.kafka.common.errors.ProducerFencedException
import org.apache.kafka.common.errors.TimeoutException
import org.apache.kafka.common.serialization.Serializer
import org.apache.kafka.common.serialization.StringSerializer
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import java.util.Properties

class TransactionalProducerTest {

    private val context = ApplicationContext.run(mapOf<String, Any>("kafka.enabled" to true, "spec.name" to "TransactionalProducerTest"))
    private val created = context.getBean(MockProducerFactory::class.java).created
    private val producer = context.getBean(TransactionalProducer::class.java)

    @AfterEach
    fun close() {
        context.close()
    }

    @Test
    fun testFailedSendRetiresTheProducer() {
        producer.send("first")
        val failure = KafkaException("send failed")
        created[0].sendException = failure

        assertSame(failure, assertThrows(KafkaException::class.java) { producer.send("lost") })
        assertTrue(created[0].closed())

        producer.send("second")
        assertEquals(listOf("first"), committed(0))
        assertEquals(listOf("second"), committed(1))
    }

    @Test
    fun testFencedProducerIsRetired() {
        producer.send("first")
        created[0].fenceProducer()

        assertThrows(ProducerFencedException::class.java) { producer.send("lost") }

        producer.send("second")
        assertEquals(listOf("second"), committed(1))
    }

    @Test
    fun testFailedCommitRetiresTheProducer() {
        producer.send("first")
        val failures = listOf(KafkaException("commit failed"), TimeoutException("commit timed out"))

        failures.forEachIndexed { i, failure ->
            created[i].commitTransactionException = failure

            assertSame(failure, assertThrows(KafkaException::class.java) { producer.send("lost") })
            assertFalse(created[i].transactionAborted())
            assertTrue(created[i].closed())

            producer.send("next")
            assertEquals(listOf("next"), committed(i + 1))
        }
    }

    @Test
    fun testInterruptedCommitRetiresTheProducer() {
        producer.send("first")
        val failure = InterruptException("commit interrupted") // interrupts this thread
        created[0].commitTransactionException = failure

        try {
            assertSame(failure, assertThrows(InterruptException::class.java) { producer.send("lost") })
        } finally {
            assertTrue(Thread.interrupted())
        }
        assertFalse(created[0].transactionAborted())
        assertTrue(created[0].closed())

        producer.send("second")
        assertEquals(listOf("second"), committed(1))
    }

    @Test
    fun testFailedCloseDoesNotHideTheFailedCommit() {
        val kafka = MockProducer(true, null, StringSerializer(), StringSerializer())
        kafka.initTransactions()
        val failure = KafkaException("commit failed")
        val closeFailure = KafkaException("close failed")
        kafka.commitTransactionException = failure
        kafka.closeException = closeFailure
        val retired = mutableListOf<Producer<*, *>>()
        val producer = TransactionalProducer(object : TransactionalProducerRegistry {
            @Suppress("UNCHECKED_CAST")
            override fun <K : Any, V : Any> getTransactionalProducer(
                clientId: String?, transactionalId: String, keyType: Argument<K>, valueType: Argument<V>
            ): Producer<K, V> = kafka as Producer<K, V>

            override fun close(producer: Producer<*, *>) {
                retired.add(producer)
            }
        })

        assertSame(failure, assertThrows(KafkaException::class.java) { producer.send("hello") })
        assertSame(closeFailure, failure.suppressed[0])
        assertEquals(listOf<Any>(kafka), retired)
    }

    private fun committed(index: Int) = created[index].history().map { it.value() }

    @Requires(property = "spec.name", value = "TransactionalProducerTest")
    @Singleton
    @Replaces(DefaultProducerFactory::class)
    class MockProducerFactory : ProducerFactory {

        val created = mutableListOf<MockProducer<*, *>>()

        override fun <K : Any, V : Any> createProducer(config: Properties, ks: Serializer<K>?, vs: Serializer<V>?): Producer<K, V> {
            val producer = MockProducer(true, null, ks, vs)
            created.add(producer)
            return producer
        }
    }
}
