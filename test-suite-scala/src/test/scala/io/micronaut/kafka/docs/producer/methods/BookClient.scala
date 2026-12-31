package io.micronaut.kafka.docs.producer.methods

import io.micronaut.configuration.kafka.annotation.{KafkaClient, KafkaKey, Topic}
import io.micronaut.context.annotation.Requires
import io.micronaut.scheduling.TaskExecutors
import org.apache.kafka.clients.producer.RecordMetadata
import reactor.core.publisher.{Flux, Mono}

@Requires(property = "spec.name", value = "ProducerMethodsTest")
//tag::clazz[]
@KafkaClient(value = "product-client", executor = TaskExecutors.BLOCKING)
trait BookClient {
//end::clazz[]

  //tag::mono[]
  @Topic(Array("my-books"))
  def sendBook(@KafkaKey author: String, book: Mono[Book]): Mono[Book]
  //end::mono[]

  //tag::flux[]
  @Topic(Array("my-books"))
  def sendBooks(@KafkaKey author: String, book: Flux[Book]): Flux[RecordMetadata]
  //end::flux[]
//tag::clazz[]
}
//end::clazz[]
