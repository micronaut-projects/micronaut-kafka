package io.micronaut.kafka.docs.seek.ops

import io.micronaut.kafka.docs.{KafkaContext, Products}
import org.awaitility.Awaitility.await
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Test

import java.util.concurrent.TimeUnit.SECONDS

class KafkaSeekOperationsTest:

  @Test
  def testProductListener(): Unit =
    KafkaContext.run("KafkaSeekOperationsTest") { ctx =>
      val consumer = ctx.getBean(classOf[ProductListener])
      await().atMost(10, SECONDS).until(() => consumer.processed.contains(Products.Product0))
      assertFalse(consumer.processed.contains(Products.Product1))
    }
