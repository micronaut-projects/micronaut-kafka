package io.micronaut.kafka.docs.producer.config

import io.micronaut.configuration.kafka.annotation.KafkaClient
import io.micronaut.context.annotation.Requires
import jakarta.inject.Singleton
import org.apache.kafka.clients.producer.{Producer, ProducerRecord}
import org.apache.kafka.common.errors.{InterruptException, TimeoutException}

import java.time.Duration
import scala.util.control.NonFatal

@Requires(property = "spec.name", value = "TransactionalProducerTest")
// tag::clazz[]
@Singleton
class TransactionalProducer(
  @KafkaClient(id = "my-client", transactionalId = "my-tx-id") producer: Producer[String, String] // <1>
) {

  // A producer has one transaction at a time, so concurrent calls wait for each other
  def send(message: String): Unit = synchronized {
    producer.beginTransaction() // <2>
    try
      producer.send(ProducerRecord("messages", message))
      commit() // <3>
    catch
      case e: (TimeoutException | InterruptException) =>
        // The broker may still complete the commit, so it must not be aborted
        producer.close(Duration.ZERO)
        throw e
      case NonFatal(e) =>
        try producer.abortTransaction() // <4>
        catch case NonFatal(abortFailure) => e.addSuppressed(abortFailure)
        throw e
  }

  private def commit(): Unit =
    try producer.commitTransaction()
    catch case _: TimeoutException => producer.commitTransaction()
}
// end::clazz[]
