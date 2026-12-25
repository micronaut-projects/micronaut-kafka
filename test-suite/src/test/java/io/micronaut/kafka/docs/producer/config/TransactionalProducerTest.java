package io.micronaut.kafka.docs.producer.config;

import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.errors.InterruptException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TransactionalProducerTest {

    private final MockProducer<String, String> kafka =
        new MockProducer<>(true, null, new StringSerializer(), new StringSerializer());
    private final TransactionalProducer producer = new TransactionalProducer(kafka);

    @BeforeEach
    void initTransactions() {
        kafka.initTransactions();
    }

    @Test
    void testCommit() {
        producer.send("hello");

        assertTrue(kafka.transactionCommitted());
        assertEquals("hello", kafka.history().get(0).value());
    }

    @Test
    void testFailedCommitIsAbortedAndReported() {
        KafkaException failure = new KafkaException("commit failed");
        kafka.commitTransactionException = failure;

        assertSame(failure, assertThrows(KafkaException.class, () -> producer.send("hello")));
        assertTrue(kafka.transactionAborted());
        assertTrue(kafka.history().isEmpty());
    }

    @Test
    void testFailedAbortDoesNotHideTheFailedCommit() {
        KafkaException failure = new KafkaException("commit failed");
        KafkaException abortFailure = new KafkaException("abort failed");
        kafka.commitTransactionException = failure;
        kafka.abortTransactionException = abortFailure;

        assertSame(failure, assertThrows(KafkaException.class, () -> producer.send("hello")));
        assertSame(abortFailure, failure.getSuppressed()[0]);
    }

    @Test
    void testCommitIsTriedAgainAfterATimeout() {
        MockProducer<String, String> slowKafka = new MockProducer<>(true, null, new StringSerializer(), new StringSerializer()) {
            private boolean timedOut;

            @Override
            public void commitTransaction() {
                if (!timedOut) {
                    timedOut = true;
                    throw new TimeoutException("commit timed out");
                }
                super.commitTransaction();
            }
        };
        slowKafka.initTransactions();

        new TransactionalProducer(slowKafka).send("hello");

        assertTrue(slowKafka.transactionCommitted());
        assertFalse(slowKafka.closed());
    }

    @Test
    void testUnknownCommitIsNotAborted() {
        TimeoutException failure = new TimeoutException("commit timed out");
        kafka.commitTransactionException = failure;

        assertSame(failure, assertThrows(TimeoutException.class, () -> producer.send("hello")));
        assertFalse(kafka.transactionAborted());
        assertTrue(kafka.closed());
    }

    @Test
    void testFailedCloseDoesNotHideTheFailedCommit() {
        TimeoutException failure = new TimeoutException("commit timed out");
        KafkaException closeFailure = new KafkaException("close failed");
        kafka.commitTransactionException = failure;
        kafka.closeException = closeFailure;

        assertSame(failure, assertThrows(TimeoutException.class, () -> producer.send("hello")));
        assertSame(closeFailure, failure.getSuppressed()[0]);
    }

    @Test
    void testProducerCanBeUsedAgainAfterAFailedSend() {
        TimeoutException failure = new TimeoutException("no metadata");
        kafka.sendException = failure;

        assertSame(failure, assertThrows(TimeoutException.class, () -> producer.send("hello")));
        assertTrue(kafka.transactionAborted());
        assertFalse(kafka.closed());

        kafka.sendException = null;
        producer.send("again");
        assertTrue(kafka.transactionCommitted());
        assertEquals("again", kafka.history().get(0).value());
    }

    @Test
    void testInterruptedCommitIsNotAborted() {
        kafka.commitTransactionException = new InterruptException("commit interrupted");

        assertThrows(InterruptException.class, () -> producer.send("hello"));
        assertTrue(Thread.interrupted());
        assertFalse(kafka.transactionAborted());
        assertTrue(kafka.closed());
    }
}
