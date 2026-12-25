package io.micronaut.kafka.docs.seek.aware

import io.micronaut.configuration.kafka.annotation.{KafkaClient, Topic}
import io.micronaut.context.annotation.Requires
import io.micronaut.kafka.docs.Product

@Requires(property = "spec.name", value = "ConsumerSeekAwareTest")
@KafkaClient
trait ProductClient:

  @Topic(Array("wonderful-products"))
  def produce(product: Product): Unit
