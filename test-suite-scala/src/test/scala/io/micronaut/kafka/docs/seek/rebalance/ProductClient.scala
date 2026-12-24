package io.micronaut.kafka.docs.seek.rebalance

import io.micronaut.configuration.kafka.annotation.{KafkaClient, Topic}
import io.micronaut.context.annotation.Requires
import io.micronaut.kafka.docs.Product

@Requires(property = "spec.name", value = "ConsumerRebalanceListenerTest")
@KafkaClient
trait ProductClient:

  @Topic(Array("fantastic-products"))
  def produce(product: Product): Unit
