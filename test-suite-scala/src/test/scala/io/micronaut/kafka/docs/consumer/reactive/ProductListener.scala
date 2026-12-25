package io.micronaut.kafka.docs.consumer.reactive

import io.micronaut.configuration.kafka.annotation.{KafkaKey, KafkaListener, Topic}
import io.micronaut.context.annotation.Requires
import io.micronaut.core.annotation.Blocking
import io.micronaut.kafka.docs.Product
import org.slf4j.LoggerFactory
import reactor.core.publisher.Mono

@Requires(property = "spec.name", value = "ReactiveProductListenerTest")
@KafkaListener
class ProductListener:

  private val log = LoggerFactory.getLogger(classOf[ProductListener])

  // tag::method[]
  @Topic(Array("reactive-products"))
  def receive(@KafkaKey brand: String, // <1>
              productPublisher: Mono[Product]): Mono[Product] = // <2>
    productPublisher.doOnSuccess { product =>
      log.info("Got Product - {} by {}", product.name, brand) // <3>
    }
  // end::method[]

  // tag::blocking[]
  @Blocking
  @Topic(Array("reactive-products"))
  def receiveBlocking(@KafkaKey brand: String, productPublisher: Mono[Product]): Mono[Product] =
    productPublisher.doOnSuccess { product =>
      log.info("Got Product - {} by {}", product.name, brand)
    }
  // end::blocking[]
