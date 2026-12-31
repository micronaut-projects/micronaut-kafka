package io.micronaut.kafka.docs.producer.config

import io.micronaut.configuration.kafka.TransactionalProducerRegistry
import io.micronaut.context.annotation.Requires
import io.micronaut.core.type.Argument
import jakarta.inject.Singleton
import org.apache.kafka.clients.producer.Producer
import org.apache.kafka.clients.producer.ProducerRecord
import java.time.Duration

@Requires(property = "spec.name", value = "TransactionalProducerTest")
// tag::clazz[]
@Singleton
class TransactionalProducer(private val registry: TransactionalProducerRegistry) {

    @Synchronized
    fun send(message: String) {
        val producer = registry.getTransactionalProducer(
            "my-client", "my-tx-id", Argument.STRING, Argument.STRING) // <1>
        try {
            producer.beginTransaction() // <2>
            producer.send(ProducerRecord("messages", message))
            producer.commitTransaction() // <3>
        } catch (e: Exception) {
            retire(producer, e)
            throw e
        }
    }

    private fun retire(producer: Producer<*, *>, failure: Exception) {
        try {
            try {
                producer.close(Duration.ZERO) // <4>
            } finally {
                registry.close(producer)
            }
        } catch (closeFailure: Exception) {
            failure.addSuppressed(closeFailure)
        }
    }
}
// end::clazz[]
