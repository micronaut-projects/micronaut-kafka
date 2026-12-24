package io.micronaut.kafka.docs

import io.micronaut.configuration.kafka.annotation.{KafkaClient, KafkaListener, OffsetReset, Topic}
import io.micronaut.context.annotation.{Property, Requires}
import io.micronaut.kafka.docs.MyTest.{MyConsumer, MyProducer}
import io.micronaut.test.extensions.junit5.annotation.MicronautTest
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.{Test, TestInstance}

import java.util.concurrent.{LinkedBlockingQueue, TimeUnit}

@Property(name = "spec.name", value = "MyTest")
@MicronautTest
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class MyTest extends AbstractKafkaTest:

  @Test
  def testKafkaRunning(producer: MyProducer, consumer: MyConsumer): Unit =
    val message = "hello"
    producer.produce(message)
    assertEquals(message, consumer.awaitMessage(15, TimeUnit.SECONDS))

object MyTest:

  @Requires(property = "spec.name", value = "MyTest")
  @KafkaClient
  trait MyProducer:
    @Topic(Array("my-topic"))
    def produce(message: String): Unit

  @Requires(property = "spec.name", value = "MyTest")
  @KafkaListener(offsetReset = OffsetReset.EARLIEST)
  class MyConsumer:
    private val consumedMessages = LinkedBlockingQueue[String]()

    @Topic(Array("my-topic"))
    def consume(message: String): Unit =
      consumedMessages.offer(message)

    def awaitMessage(timeout: Long, timeUnit: TimeUnit): String =
      consumedMessages.poll(timeout, timeUnit)
