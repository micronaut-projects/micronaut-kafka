package io.micronaut.kafka.docs.seek.rebalance

import io.micronaut.context.annotation.Requires
import io.micronaut.kafka.docs.Products
import jakarta.inject.Singleton

@Singleton
@Requires(property = "spec.name", value = "ConsumerRebalanceListenerTest")
class ProductListenerConfiguration(producer: ProductClient):

  // Records are produced before ProductListener rebalances
  producer.produce(Products.Product0)
  producer.produce(Products.Product1)
