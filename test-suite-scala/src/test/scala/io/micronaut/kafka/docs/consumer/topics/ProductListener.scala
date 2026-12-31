package io.micronaut.kafka.docs.consumer.topics

import io.micronaut.configuration.kafka.annotation.{KafkaKey, KafkaListener, Topic}
import io.micronaut.context.annotation.Requires
import org.slf4j.LoggerFactory

@Requires(property = "spec.name", value = "TopicsProductListenerTest")
@KafkaListener
class ProductListener:

  private val log = LoggerFactory.getLogger(classOf[ProductListener])

  // tag::multiTopics[]
  @Topic(Array("fun-products", "awesome-products"))
  def receiveMultiTopics(@KafkaKey brand: String, name: String): Unit =
    log.info("Got Product - {} by {}", name, brand)
  // end::multiTopics[]

  // tag::patternTopics[]
  @Topic(patterns = Array("products-\\w+"))
  def receivePatternTopics(@KafkaKey brand: String, name: String): Unit =
    log.info("Got Product - {} by {}", name, brand)
  // end::patternTopics[]
