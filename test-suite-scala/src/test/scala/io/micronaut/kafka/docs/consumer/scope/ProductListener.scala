package io.micronaut.kafka.docs.consumer.scope

import io.micronaut.context.annotation.Requires
// tag::imports[]
import io.micronaut.configuration.kafka.annotation.{KafkaListener, KafkaScope, OffsetReset, Topic}

import java.util.UUID
// end::imports[]

@Requires(property = "spec.name", value = "KafkaScopeTest")
// tag::listener[]
@KafkaListener(offsetReset = OffsetReset.EARLIEST)
class ProductListener(productMetadata: ProductMetadata) {

  @Topic(Array("products"))
  def receive(product: String): Unit =
    println(s"Received $product with correlation ${productMetadata.correlationId}")
}

// tag::scope[]
@KafkaScope
class ProductMetadata {
  val correlationId: String = UUID.randomUUID().toString
}
// end::scope[]
// end::listener[]
