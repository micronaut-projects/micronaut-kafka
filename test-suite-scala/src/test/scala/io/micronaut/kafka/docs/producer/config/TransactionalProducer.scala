package io.micronaut.kafka.docs.producer.config

import io.micronaut.configuration.kafka.annotation.KafkaClient
import io.micronaut.context.annotation.Requires
import jakarta.inject.Singleton
import org.apache.kafka.clients.producer.{Producer, ProducerRecord}

import scala.util.control.NonFatal

@Requires(property = "spec.name", value = "TransactionalProducerTest")
// tag::clazz[]
@Singleton
class TransactionalProducer(
  @KafkaClient(id = "my-client", transactionalId = "my-tx-id") producer: Producer[String, String] // <1>
) {

  def send(message: String): Unit =
    try
      producer.beginTransaction() // <2>
      producer.send(ProducerRecord("messages", message))
      producer.commitTransaction() // <3>
    catch
      case NonFatal(e) =>
        producer.abortTransaction() // <4>
        throw e
}
// end::clazz[]
