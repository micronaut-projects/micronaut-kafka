package io.micronaut.kafka.docs.consumer.errors

import io.micronaut.configuration.kafka.annotation.{KafkaListener, Topic}
import io.micronaut.context.annotation.Requires
import io.micronaut.messaging.MessageHeaders

@Requires(property = "spec.name", value = "RetryTopicProductListenerTest")
// tag::dlt[]
@KafkaListener("product-retry-dlt-group")
class RetryTopicProductDltListener {

  @Topic(Array("products-dlt"))
  def receive(product: String, headers: MessageHeaders): Unit =
    val originalTopic = headers.get("micronaut-kafka-original-topic", classOf[String]).orElse("unknown")
    println(s"Routing $product from $originalTopic to the dead letter topic")
}
// end::dlt[]
