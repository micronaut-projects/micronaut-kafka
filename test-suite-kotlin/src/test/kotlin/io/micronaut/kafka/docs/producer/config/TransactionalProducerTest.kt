package io.micronaut.kafka.docs.producer.config

import org.apache.kafka.clients.producer.MockProducer
import org.apache.kafka.common.KafkaException
import org.apache.kafka.common.errors.InterruptException
import org.apache.kafka.common.errors.TimeoutException
import org.apache.kafka.common.serialization.StringSerializer
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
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

    @Test
    fun testCommitIsTriedAgainAfterATimeout() {
        val slowKafka = object : MockProducer<String, String>(true, null, StringSerializer(), StringSerializer()) {
            private var timedOut = false

            override fun commitTransaction() {
                if (!timedOut) {
                    timedOut = true
                    throw TimeoutException("commit timed out")
                }
                super.commitTransaction()
            }
        }
        slowKafka.initTransactions()

        TransactionalProducer(slowKafka).send("hello")

        assertTrue(slowKafka.transactionCommitted())
        assertFalse(slowKafka.closed())
    }

    @Test
    fun testUnknownCommitIsNotAborted() {
        val failure = TimeoutException("commit timed out")
        kafka.commitTransactionException = failure

        assertSame(failure, assertThrows(TimeoutException::class.java) { producer.send("hello") })
        assertFalse(kafka.transactionAborted())
        assertTrue(kafka.closed())
    }

    @Test
    fun testFailedCloseDoesNotHideTheFailedCommit() {
        val failure = TimeoutException("commit timed out")
        val closeFailure = KafkaException("close failed")
        kafka.commitTransactionException = failure
        kafka.closeException = closeFailure

        assertSame(failure, assertThrows(TimeoutException::class.java) { producer.send("hello") })
        assertSame(closeFailure, failure.suppressed[0])
    }

    @Test
    fun testProducerCanBeUsedAgainAfterAFailedSend() {
        val failure = TimeoutException("no metadata")
        kafka.sendException = failure

        assertSame(failure, assertThrows(TimeoutException::class.java) { producer.send("hello") })
        assertTrue(kafka.transactionAborted())
        assertFalse(kafka.closed())

        kafka.sendException = null
        producer.send("again")
        assertTrue(kafka.transactionCommitted())
        assertEquals("again", kafka.history()[0].value())
    }

    @Test
    fun testInterruptedCommitIsNotAborted() {
        kafka.commitTransactionException = InterruptException("commit interrupted")

        assertThrows(InterruptException::class.java) { producer.send("hello") }
        assertTrue(Thread.interrupted())
        assertFalse(kafka.transactionAborted())
        assertTrue(kafka.closed())
    }
}
