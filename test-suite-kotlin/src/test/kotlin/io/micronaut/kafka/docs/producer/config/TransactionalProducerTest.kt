package io.micronaut.kafka.docs.producer.config

import org.apache.kafka.clients.producer.MockProducer
import org.apache.kafka.common.KafkaException
import org.apache.kafka.common.serialization.StringSerializer
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test

class TransactionalProducerTest {

    private val kafka = MockProducer(true, null, StringSerializer(), StringSerializer())
    private val producer = TransactionalProducer(kafka)

    @BeforeEach
    fun initTransactions() {
        kafka.initTransactions()
    }

    @Test
    fun testCommit() {
        producer.send("hello")

        assertTrue(kafka.transactionCommitted())
        assertEquals("hello", kafka.history()[0].value())
    }

    @Test
    fun testFailedCommitIsAbortedAndReported() {
        val failure = KafkaException("commit failed")
        kafka.commitTransactionException = failure

        assertSame(failure, assertThrows(KafkaException::class.java) { producer.send("hello") })
        assertTrue(kafka.transactionAborted())
        assertTrue(kafka.history().isEmpty())
    }

    @Test
    fun testFailedAbortDoesNotHideTheFailedCommit() {
        val failure = KafkaException("commit failed")
        val abortFailure = KafkaException("abort failed")
        kafka.commitTransactionException = failure
        kafka.abortTransactionException = abortFailure

        assertSame(failure, assertThrows(KafkaException::class.java) { producer.send("hello") })
        assertSame(abortFailure, failure.suppressed[0])
    }
}
