package io.micronaut.kafka.docs.consumer.sendto

import io.micronaut.configuration.kafka.annotation.{KafkaKey, KafkaListener, OffsetReset, Topic}
import io.micronaut.context.annotation.Requires
import org.slf4j.LoggerFactory

import scala.collection.concurrent.TrieMap

@Requires(property = "spec.name", value = "SendToProductListenerTest")
@KafkaListener(offsetReset = OffsetReset.EARLIEST)
class QuantityListener:

  private val log = LoggerFactory.getLogger(classOf[QuantityListener])

  val quantities: TrieMap[String, Int] = TrieMap()

  @Topic(Array("product-quantities"))
  def receive(@KafkaKey brand: String, quantity: Int): Unit =
    log.info("Got quantity - {} by {}", quantity, brand)
    quantities.put(brand, quantity)
