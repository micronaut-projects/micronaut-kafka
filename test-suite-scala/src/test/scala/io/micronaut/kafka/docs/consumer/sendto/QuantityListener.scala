package io.micronaut.kafka.docs.consumer.sendto

import io.micronaut.configuration.kafka.annotation.{KafkaKey, KafkaListener, OffsetReset, Topic}
import io.micronaut.context.annotation.Requires
import org.slf4j.LoggerFactory

@Requires(property = "spec.name", value = "SendToProductListenerTest")
@KafkaListener(offsetReset = OffsetReset.EARLIEST)
class QuantityListener:

  private val log = LoggerFactory.getLogger(classOf[QuantityListener])

  @volatile var quantity: Option[Int] = None

  @Topic(Array("product-quantities"))
  def receive(@KafkaKey brand: String, quantity: Int): Unit =
    log.info("Got quantity - {} by {}", quantity, brand)
    this.quantity = Some(quantity)
