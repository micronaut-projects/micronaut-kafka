package io.micronaut.kafka.docs.producer.fallback

import io.micronaut.context.annotation.Property
import io.micronaut.test.extensions.junit5.annotation.MicronautTest
import org.junit.jupiter.api.Assertions.{assertInstanceOf, assertThrows}
import org.junit.jupiter.api.Test

@MicronautTest
@Property(name = "spec.name", value = "MessageClientFallbackTest")
@Property(name = "kafka.enabled", value = "false")
class MessageClientFallbackTest(client: MessageClient):

  @Test
  def contextContainsFallbackBean(): Unit =
    assertInstanceOf(classOf[MessageClientFallback], client)
    assertThrows(classOf[UnsupportedOperationException], () => client.send("message"))
