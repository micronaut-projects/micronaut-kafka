package io.micronaut.kafka.docs.consumer.config

import io.micronaut.configuration.kafka.annotation.{KafkaClient, KafkaKey, Topic}
import io.micronaut.context.annotation.Requires
import io.micronaut.kafka.docs.Product

@Requires(property = "spec.name", value = "ConfigProductListenerTest")
@KafkaClient("product-client")
trait ProductClient:

  @Topic(Array("awesome-products"))
  def send(@KafkaKey brand: String, product: Product): Unit
