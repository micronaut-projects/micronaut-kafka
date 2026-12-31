package io.micronaut.kafka.docs.consumer.errors

import io.micronaut.configuration.kafka.annotation.{KafkaClient, Topic}
import io.micronaut.context.annotation.Requires

@Requires(property = "spec.name", value = "RetryTopicProductListenerTest")
// tag::client[]
@KafkaClient("product-client")
trait RetryTopicProductClient {

  @Topic(Array("products"))
  def sendProduct(product: String): Unit
}
// end::client[]
