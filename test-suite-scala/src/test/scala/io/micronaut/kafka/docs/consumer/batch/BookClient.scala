package io.micronaut.kafka.docs.consumer.batch

import io.micronaut.configuration.kafka.annotation.{KafkaClient, Topic}
import io.micronaut.context.annotation.Requires
import org.apache.kafka.clients.producer.RecordMetadata
import reactor.core.publisher.Flux

@Requires(property = "spec.name", value = "BatchBookListenerTest")
// tag::clazz[]
@KafkaClient(batch = true)
trait BookClient {
// end::clazz[]

  // tag::lists[]
  @Topic(Array("books"))
  def sendList(books: java.util.List[Book]): Unit
  // end::lists[]

  // tag::arrays[]
  @Topic(Array("books"))
  def sendBooks(books: Array[Book]): Unit
  // end::arrays[]

  // tag::reactive[]
  @Topic(Array("books"))
  def send(books: java.util.List[Book]): Flux[RecordMetadata]
  // end::reactive[]

  // tag::flux[]
  @Topic(Array("books"))
  def send(books: Flux[Book]): Flux[RecordMetadata]
  // end::flux[]
}
