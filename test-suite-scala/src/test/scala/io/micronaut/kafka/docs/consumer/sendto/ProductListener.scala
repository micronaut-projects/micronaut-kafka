package io.micronaut.kafka.docs.consumer.sendto

// tag::imports[]
import io.micronaut.configuration.kafka.annotation.{KafkaKey, KafkaListener, OffsetReset, Topic}
import io.micronaut.context.annotation.Requires
import io.micronaut.kafka.docs.Product
import io.micronaut.messaging.annotation.SendTo
import org.slf4j.LoggerFactory
import reactor.core.publisher.Mono
// end::imports[]

@Requires(property = "spec.name", value = "SendToProductListenerTest")
@KafkaListener(offsetReset = OffsetReset.EARLIEST)
class ProductListener:

  private val log = LoggerFactory.getLogger(classOf[ProductListener])

  // tag::method[]
  @Topic(Array("sendto-products")) // <1>
  @SendTo(Array("product-quantities")) // <2>
  def receive(@KafkaKey brand: String, product: Product): Int =
    log.info("Got Product - {} by {}", product.name, brand)
    product.quantity // <3>
  // end::method[]

  // tag::reactive[]
  @Topic(Array("sendto-products")) // <1>
  @SendTo(Array("product-quantities")) // <2>
  def receiveProduct(@KafkaKey brand: String, productSingle: Mono[Product]): Mono[Int] =
    productSingle.map { product =>
      log.info("Got Product - {} by {}", product.name, brand)
      product.quantity // <3>
    }
  // end::reactive[]
