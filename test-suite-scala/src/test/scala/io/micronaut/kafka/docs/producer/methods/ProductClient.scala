package io.micronaut.kafka.docs.producer.methods

import io.micronaut.configuration.kafka.annotation.{KafkaClient, KafkaKey, Topic}
import io.micronaut.context.annotation.Requires
import io.micronaut.messaging.annotation.MessageHeader
import org.apache.kafka.common.header.{Header, Headers}

import java.util.Collection as JCollection

@Requires(property = "spec.name", value = "ProducerMethodsTest")
@KafkaClient("product-client")
trait ProductClient:

  // tag::key[]
  @Topic(Array("my-products"))
  def sendProduct(@KafkaKey brand: String, name: String): Unit
  // end::key[]

  // tag::messageheader[]
  @Topic(Array("my-products"))
  def sendProduct(@KafkaKey brand: String, name: String, @MessageHeader("My-Header") myHeader: String): Unit
  // end::messageheader[]

  // tag::collectionheaders[]
  @Topic(Array("my-bicycles"))
  def sendBicycle(@KafkaKey brand: String, model: String, headers: java.util.Collection[Header]): Unit
  // end::collectionheaders[]

  // tag::kafkaheaders[]
  @Topic(Array("my-bicycles"))
  def sendBicycle(@KafkaKey brand: String, model: String, headers: Headers): Unit
  // end::kafkaheaders[]
