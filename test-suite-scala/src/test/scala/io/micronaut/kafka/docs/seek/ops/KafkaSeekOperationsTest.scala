package io.micronaut.kafka.docs.seek.ops

import io.micronaut.kafka.docs.{KafkaBroker, KafkaContext, Products}
import org.awaitility.Awaitility.await
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Test

import java.util.UUID
import java.util.concurrent.TimeUnit.SECONDS

class KafkaSeekOperationsTest:

  @Test
  def testProductListener(): Unit =
    val group = s"seek-${UUID.randomUUID()}"
    KafkaContext.run("KafkaSeekOperationsTest", "micronaut.application.name" -> group) { ctx =>
      val consumer = ctx.getBean(classOf[ProductListener])
      await().atMost(10, SECONDS).until(() => consumer.processed.contains(Products.Product0))
      // Both records are behind the consumer, and it has not processed the second one
      await().atMost(30, SECONDS).until { () =>
        KafkaBroker.committedOffsets(group, "amazing-products").get(0).exists(_.offset >= 2)
      }
      assertFalse(consumer.processed.contains(Products.Product1))
    }
