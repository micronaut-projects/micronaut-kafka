package io.micronaut.kafka.docs.consumer.config

import io.micronaut.kafka.docs.{KafkaContext, Product}
import org.junit.jupiter.api.Test

class ConfigProductListenerTest:

  @Test
  def testSendProduct(): Unit =
    KafkaContext.run("ConfigProductListenerTest", "kafka.consumers.default.auto.offset.reset" -> "earliest") { ctx =>
      KafkaContext.awaitLog[ProductListener]("Got Product - Blue Trainers by Nike") {
        ctx.getBean(classOf[ProductClient]).send("Nike", Product("Blue Trainers", 5))
      }
    }
