package io.micronaut.kafka.docs.quickstart

import io.micronaut.kafka.docs.KafkaContext
import org.junit.jupiter.api.Test

class QuickstartTest:

  @Test
  def testSendProduct(): Unit =
    KafkaContext.run("QuickstartTest") { applicationContext =>
      KafkaContext.awaitLog[ProductListener]("Got Product - Blue Trainers by Nike") {
        // tag::quickstart[]
        val client = applicationContext.getBean(classOf[ProductClient])
        client.sendProduct("Nike", "Blue Trainers")
        // end::quickstart[]
      }
    }
