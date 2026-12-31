package io.micronaut.kafka.docs.consumer.sendto

import io.micronaut.configuration.kafka.annotation.{KafkaClient, Topic}
import io.micronaut.context.annotation.Requires

@Requires(property = "spec.name", value = "WordCounterTest")
@KafkaClient("word-counter-producer")
trait WordCounterClient:

  @Topic(Array("tx-incoming-strings"))
  def send(words: String): Unit
