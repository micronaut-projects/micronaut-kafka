package io.micronaut.kafka.docs.producer.config;

import io.micronaut.configuration.kafka.annotation.KafkaClient;
import io.micronaut.context.annotation.Requires;
import jakarta.inject.Singleton;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.InterruptException;
import org.apache.kafka.common.errors.TimeoutException;

import java.time.Duration;

@Requires(property = "spec.name", value = "TransactionalProducerTest")
// tag::clazz[]
@Singleton
public class TransactionalProducer {

    private final Producer<String, String> producer;

    public TransactionalProducer(@KafkaClient(id = "my-client", transactionalId = "my-tx-id") Producer<String, String> producer) {
        this.producer = producer; // <1>
    }

    public synchronized void send(String message) {
        producer.beginTransaction(); // <2>
        try {
            producer.send(new ProducerRecord<>("messages", message));
            commit(); // <3>
        } catch (TimeoutException | InterruptException e) {
            producer.close(Duration.ZERO); // <4>
            throw e;
        } catch (Exception e) {
            try {
                producer.abortTransaction(); // <5>
            } catch (Exception abortFailure) {
                e.addSuppressed(abortFailure);
            }
            throw e;
        }
    }

    private void commit() {
        try {
            producer.commitTransaction();
        } catch (TimeoutException ignored) {
            producer.commitTransaction();
        }
    }
}
// end::clazz[]
