package io.micronaut.kafka.docs.consumer.errors

import io.micronaut.configuration.kafka.annotation.{ErrorStrategy, ErrorStrategyValue, KafkaListener, Topic}
import io.micronaut.context.annotation.Requires
import io.micronaut.messaging.MessageHeaders

@Requires(property = "spec.name", value = "RetryTopicProductListenerTest")
// tag::listener[]
@KafkaListener(
  value = "product-retry-group",
  errorStrategy = new ErrorStrategy(
    value = ErrorStrategyValue.RETRY_TOPIC_ON_ERROR,
    retryTopicSuffixes = Array("-retry-5s", "-retry-30s"),
    retryTopicDelays = Array("5s", "30s"),
    dlq = "products-dlt"
  )
)
class RetryTopicProductListener {

  @Topic(Array("products"))
  def receive(product: String, headers: MessageHeaders): Unit =
    val retryAttempt = headers.get("micronaut-kafka-retry-attempt", classOf[String]).orElse("initial")
    val sourceTopic = headers.get("micronaut-kafka-original-topic", classOf[String]).orElse("products")
    println(s"Processing $product from $sourceTopic (attempt=$retryAttempt)")
}
// end::listener[]
