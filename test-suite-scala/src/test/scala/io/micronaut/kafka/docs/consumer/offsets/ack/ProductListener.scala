package io.micronaut.kafka.docs.consumer.offsets.ack

import io.micronaut.configuration.kafka.annotation.OffsetReset.EARLIEST
import io.micronaut.configuration.kafka.annotation.OffsetStrategy.DISABLED
import io.micronaut.configuration.kafka.annotation.{KafkaListener, Topic}
import io.micronaut.context.annotation.Requires
import io.micronaut.kafka.docs.Product
import io.micronaut.messaging.Acknowledgement

@Requires(property = "spec.name", value = "AckProductListenerTest")
// tag::clazz[]
@KafkaListener(offsetReset = EARLIEST, offsetStrategy = DISABLED) // <1>
class ProductListener {

  @Topic(Array("awesome-products"))
  def receive(product: Product, acknowledgement: Acknowledgement): Unit = // <2>

    // process product record

    acknowledgement.ack() // <3>
}
// end::clazz[]
