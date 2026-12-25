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
    var committing = false
    try
      producer.send(ProducerRecord("messages", message))
      committing = true
      commit() // <3>
    catch
      case NonFatal(e) =>
        try
          e match
            // The broker may still complete the commit, so it must not be aborted
            case _: (TimeoutException | InterruptException) if committing => producer.close(Duration.ZERO)
            case _ => producer.abortTransaction() // <4>
        catch case NonFatal(cleanUpFailure) => e.addSuppressed(cleanUpFailure)
        throw e
  }

  private def commit(): Unit =
    try producer.commitTransaction()
    catch case _: TimeoutException => producer.commitTransaction()
}
// end::clazz[]
