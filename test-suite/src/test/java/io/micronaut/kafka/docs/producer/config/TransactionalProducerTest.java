package io.micronaut.kafka.docs.producer.config;

import io.micronaut.configuration.kafka.DefaultProducerFactory;
import io.micronaut.configuration.kafka.ProducerFactory;
import io.micronaut.configuration.kafka.TransactionalProducerRegistry;
import io.micronaut.context.ApplicationContext;
import io.micronaut.context.annotation.Replaces;
import io.micronaut.context.annotation.Requires;
import io.micronaut.core.type.Argument;
import jakarta.inject.Singleton;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.errors.InterruptException;
import org.apache.kafka.common.errors.ProducerFencedException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.serialization.Serializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TransactionalProducerTest {

    private final ApplicationContext context = ApplicationContext.run(Map.of("kafka.enabled", true, "spec.name", "TransactionalProducerTest"));
    private final List<MockProducer<?, ?>> created = context.getBean(MockProducerFactory.class).created;
    private final TransactionalProducer producer = context.getBean(TransactionalProducer.class);

    @AfterEach
    void close() {
        context.close();
    }

    @Test
    void testFailedSendRetiresTheProducer() {
        producer.send("first");
        KafkaException failure = new KafkaException("send failed");
        created.get(0).sendException = failure;

        assertSame(failure, assertThrows(KafkaException.class, () -> producer.send("lost")));
        assertTrue(created.get(0).closed());

        producer.send("second");
        assertEquals(List.of("first"), committed(0));
        assertEquals(List.of("second"), committed(1));
    }

    @Test
    void testFencedProducerIsRetired() {
        producer.send("first");
        created.get(0).fenceProducer();

        assertThrows(ProducerFencedException.class, () -> producer.send("lost"));

        producer.send("second");
        assertEquals(List.of("second"), committed(1));
    }

    @Test
    void testFailedCommitRetiresTheProducer() {
        producer.send("first");
        List<KafkaException> failures = List.of(new KafkaException("commit failed"), new TimeoutException("commit timed out"));

        for (int i = 0; i < failures.size(); i++) {
            created.get(i).commitTransactionException = failures.get(i);

            assertSame(failures.get(i), assertThrows(KafkaException.class, () -> producer.send("lost")));
            assertFalse(created.get(i).transactionAborted());
            assertTrue(created.get(i).closed());

            producer.send("next");
            assertEquals(List.of("next"), committed(i + 1));
        }
    }

    @Test
    void testInterruptedCommitRetiresTheProducer() {
        producer.send("first");
        InterruptException failure = new InterruptException("commit interrupted"); // interrupts this thread
        created.get(0).commitTransactionException = failure;

        try {
            assertSame(failure, assertThrows(InterruptException.class, () -> producer.send("lost")));
        } finally {
            assertTrue(Thread.interrupted());
        }
        assertFalse(created.get(0).transactionAborted());
        assertTrue(created.get(0).closed());

        producer.send("second");
        assertEquals(List.of("second"), committed(1));
    }

    @Test
    void testFailedCloseDoesNotHideTheFailedCommit() {
        MockProducer<String, String> kafka = new MockProducer<>(true, null, new StringSerializer(), new StringSerializer());
        kafka.initTransactions();
        KafkaException failure = new KafkaException("commit failed");
        KafkaException closeFailure = new KafkaException("close failed");
        kafka.commitTransactionException = failure;
        kafka.closeException = closeFailure;
        List<Producer<?, ?>> retired = new ArrayList<>();
        TransactionalProducer producer = new TransactionalProducer(new TransactionalProducerRegistry() {
            @Override
            @SuppressWarnings("unchecked")
            public <K, V> Producer<K, V> getTransactionalProducer(String clientId, String transactionalId, Argument<K> keyType, Argument<V> valueType) {
                return (Producer<K, V>) kafka;
            }

            @Override
            public void close(Producer<?, ?> producer) {
                retired.add(producer);
            }
        });

        assertSame(failure, assertThrows(KafkaException.class, () -> producer.send("hello")));
        assertSame(closeFailure, failure.getSuppressed()[0]);
        assertEquals(List.of(kafka), retired);
    }

    private List<Object> committed(int index) {
        return created.get(index).history().stream().<Object>map(message -> message.value()).toList();
    }

    @Requires(property = "spec.name", value = "TransactionalProducerTest")
    @Singleton
    @Replaces(DefaultProducerFactory.class)
    static class MockProducerFactory implements ProducerFactory {

        final List<MockProducer<?, ?>> created = new ArrayList<>();

        @Override
        public <K, V> Producer<K, V> createProducer(Properties config, Serializer<K> ks, Serializer<V> vs) {
            MockProducer<K, V> producer = new MockProducer<>(true, null, ks, vs);
            created.add(producer);
            return producer;
        }
    }
}
