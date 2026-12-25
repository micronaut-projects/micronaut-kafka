package io.micronaut.kafka.docs.consumer.config

import io.micronaut.kafka.docs.{KafkaBroker, KafkaContext, Product}
import org.awaitility.Awaitility.await
import org.junit.jupiter.api.Test

import java.util.concurrent.TimeUnit.SECONDS

class ConfigProductListenerTest:

  @Test
  def testSendProduct(): Unit =
    KafkaContext.run("ConfigProductListenerTest", "kafka.consumers.default.auto.offset.reset" -> "earliest") { ctx =>
      KafkaContext.awaitLog[ProductListener]("Got Product - Blue Trainers by Nike") {
        ctx.getBean(classOf[ProductClient]).send("Nike", Product("Blue Trainers", 5))
      }

      // Each of the two methods owns a partition before the records are sent, so each has to receive its own
      await().atMost(30, SECONDS).ignoreExceptions().until(() => KafkaBroker.assignedMembers("products", "awesome-products") == 2)
      for (partition, color) <- Map(0 -> "Red", 1 -> "Green") do
        KafkaContext.awaitLog[ProductListener](s"Got Product - $color Trainers by Nike") {
          KafkaBroker.send("awesome-products", partition, "Nike", s"""{"name":"$color Trainers","quantity":5}""")
        }
    }
