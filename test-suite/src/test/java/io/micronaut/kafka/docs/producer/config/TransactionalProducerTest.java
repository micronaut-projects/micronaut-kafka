package io.micronaut.kafka.docs.producer.config;

import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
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
}
