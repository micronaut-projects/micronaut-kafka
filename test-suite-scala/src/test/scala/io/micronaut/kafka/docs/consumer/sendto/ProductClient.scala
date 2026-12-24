package io.micronaut.kafka.docs.consumer.sendto

import io.micronaut.configuration.kafka.annotation.{KafkaClient, KafkaKey, Topic}
import io.micronaut.context.annotation.Requires
import io.micronaut.kafka.docs.Product

@Requires(property = "spec.name", value = "SendToProductListenerTest")
@KafkaClient("product-client")
trait ProductClient:

  @Topic(Array("sendto-products"))
  def send(@KafkaKey brand: String, product: Product): Unit
