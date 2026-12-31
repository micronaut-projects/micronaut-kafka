package io.micronaut.kafka.docs.consumer.sendto

import io.micronaut.kafka.docs.{KafkaContext, Product}
import org.awaitility.Awaitility.await
import org.junit.jupiter.api.Test

import java.util.concurrent.TimeUnit.SECONDS

class SendToProductListenerTest:

  @Test
  def testSendProduct(): Unit =
    KafkaContext.run("SendToProductListenerTest") { ctx =>
      ctx.getBean(classOf[ProductClient]).send("Nike", Product("Blue Trainers", 5))

      val listener = ctx.getBean(classOf[QuantityListener])
      await().atMost(10, SECONDS).until(() => listener.quantities.get("Nike").contains(5))
    }
