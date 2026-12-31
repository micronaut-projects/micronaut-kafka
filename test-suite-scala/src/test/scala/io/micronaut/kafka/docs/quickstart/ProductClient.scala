package io.micronaut.kafka.docs.quickstart

// tag::imports[]
import io.micronaut.configuration.kafka.annotation.{KafkaClient, KafkaKey, Topic}
import io.micronaut.context.annotation.Requires
// end::imports[]

@Requires(property = "spec.name", value = "QuickstartTest")
// tag::clazz[]
@KafkaClient // <1>
trait ProductClient {

  @Topic(Array("my-products")) // <2>
  def sendProduct(@KafkaKey brand: String, name: String): Unit // <3>

  def sendProduct(@Topic topic: String, @KafkaKey brand: String, name: String): Unit // <4>
}
// end::clazz[]
