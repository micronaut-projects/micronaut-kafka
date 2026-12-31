package io.micronaut.kafka.docs.streams

// tag::imports[]
import io.micronaut.configuration.kafka.annotation.{KafkaClient, Topic}
import io.micronaut.context.annotation.Requires
// end::imports[]

@Requires(property = "spec.name", value = "WordCountStreamTest")
// tag::clazz[]
@KafkaClient
trait WordCountClient {

  @Topic(Array("streams-plaintext-input"))
  def publishSentence(sentence: String): Unit
}
// end::clazz[]
