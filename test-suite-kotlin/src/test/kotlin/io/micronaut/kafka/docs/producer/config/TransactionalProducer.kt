package io.micronaut.kafka.docs.producer.config

import io.micronaut.configuration.kafka.annotation.KafkaClient
import io.micronaut.context.annotation.Requires
import jakarta.inject.Singleton
import org.apache.kafka.clients.producer.Producer
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.errors.InterruptException
import org.apache.kafka.common.errors.TimeoutException
import java.time.Duration

@Requires(property = "spec.name", value = "TransactionalProducerTest")
// tag::clazz[]
@Singleton
class TransactionalProducer(
    @KafkaClient(id = "my-client", transactionalId = "my-tx-id") private val producer: Producer<String, String> // <1>
) {

    @Synchronized
    fun send(message: String) {
        producer.beginTransaction() // <2>
        var committing = false
        try {
            producer.send(ProducerRecord("messages", message))
            committing = true
            commit() // <3>
        } catch (e: Exception) {
            try {
                if (committing && (e is TimeoutException || e is InterruptException)) {
                    producer.close(Duration.ZERO) // <4>
                } else {
                    producer.abortTransaction() // <5>
                }
            } catch (cleanUpFailure: Exception) {
                e.addSuppressed(cleanUpFailure)
            }
            throw e
        }
    }

    private fun commit() {
        try {
            producer.commitTransaction()
        } catch (e: TimeoutException) {
            producer.commitTransaction()
        }
    }
}
// end::clazz[]
