package io.micronaut.kafka.docs.seek.ops

import io.micronaut.configuration.kafka.annotation.{KafkaClient, Topic}
import io.micronaut.context.annotation.Requires
import io.micronaut.kafka.docs.Product

@Requires(property = "spec.name", value = "KafkaSeekOperationsTest")
@KafkaClient
trait ProductClient:

  @Topic(Array("amazing-products"))
  def produce(product: Product): Unit
