package io.micronaut.kafka.docs.producer.fallback

import io.micronaut.configuration.kafka.annotation.{KafkaClient, Topic}
import io.micronaut.context.annotation.Requires

@Requires(property = "spec.name", value = "MessageClientFallbackSpec")
@KafkaClient
trait MessageClient:

  @Topic(Array("messages"))
  def send(message: String): Unit
