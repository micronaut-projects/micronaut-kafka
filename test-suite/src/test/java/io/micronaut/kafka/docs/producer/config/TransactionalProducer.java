package io.micronaut.kafka.docs.producer.config;

import io.micronaut.configuration.kafka.TransactionalProducerRegistry;
import io.micronaut.context.annotation.Requires;
import io.micronaut.core.type.Argument;
import jakarta.inject.Singleton;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;

import java.time.Duration;

@Requires(property = "spec.name", value = "TransactionalProducerTest")
// tag::clazz[]
@Singleton
public class TransactionalProducer {

    private final TransactionalProducerRegistry registry;

    public TransactionalProducer(TransactionalProducerRegistry registry) {
        this.registry = registry;
    }

    public synchronized void send(String message) {
        Producer<String, String> producer = registry.getTransactionalProducer(
            "my-client", "my-tx-id", Argument.STRING, Argument.STRING); // <1>
        try {
            producer.beginTransaction(); // <2>
            producer.send(new ProducerRecord<>("messages", message));
            producer.commitTransaction(); // <3>
        } catch (Exception e) {
            retire(producer, e);
            throw e;
        }
    }

    private void retire(Producer<?, ?> producer, Exception failure) {
        try {
            try {
                producer.close(Duration.ZERO); // <4>
            } finally {
                registry.close(producer);
            }
        } catch (Exception closeFailure) {
            failure.addSuppressed(closeFailure);
        }
    }
}
// end::clazz[]
