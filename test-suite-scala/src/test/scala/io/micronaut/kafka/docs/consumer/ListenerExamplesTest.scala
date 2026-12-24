package io.micronaut.kafka.docs.consumer

import io.micronaut.configuration.kafka.annotation.{KafkaListener, OffsetReset, Topic}
import io.micronaut.context.annotation.Requires
import io.micronaut.kafka.docs.consumer.scope.ProductMetadata
import io.micronaut.kafka.docs.{KafkaBroker, KafkaContext}
import org.awaitility.Awaitility.await
import org.junit.jupiter.api.Assertions.{assertEquals, assertNotEquals}
import org.junit.jupiter.api.Test

import java.util.UUID
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.TimeUnit.SECONDS

/** Runs the listeners of the guide that no other test runs. */
class ListenerExamplesTest:

  private val earliest = "kafka.consumers.default.auto.offset.reset" -> "earliest"

  @Test
  def testBatchListener(): Unit =
    KafkaContext.run("BatchBookListenerTest", earliest) { _ =>
      for partition <- 0 to 2 do
        KafkaContext.awaitLog[batch.BookListener](s"Got Book = Volume $partition") {
          KafkaBroker.send("all-the-books", partition, "key", s"""{"title":"Volume $partition"}""")
        }
    }

  @Test
  def testBatchAcknowledgement(): Unit =
    val group = s"batch-${UUID.randomUUID()}"
    KafkaContext.run("BatchManualAckSpec", "micronaut.application.name" -> group) { _ =>
      for partition <- 0 to 2 do KafkaBroker.send("all-the-books", partition, "key", """{"title":"The Stand"}""")
      awaitCommitted(group, "all-the-books", 0, 1, 2)
    }

  @Test
  def testAcknowledgement(): Unit =
    val group = s"ack-${UUID.randomUUID()}"
    KafkaContext.run("AckProductListenerTest", "micronaut.application.name" -> group) { _ =>
      KafkaBroker.send("awesome-products", 0, "Nike", """{"name":"Trainers","quantity":1}""")
      awaitCommitted(group, "awesome-products", 0)
    }

  @Test
  def testManualCommit(): Unit =
    val group = s"manual-${UUID.randomUUID()}"
    KafkaContext.run("ManualProductListenerTest", "micronaut.application.name" -> group) { _ =>
      KafkaBroker.send("awesome-products", 0, "Nike", """{"name":"Trainers","quantity":1}""")
      awaitCommitted(group, "awesome-products", 0)
      assertEquals("my metadata", KafkaBroker.committedOffsets(group, "awesome-products")(0).metadata)
    }

  @Test
  def testReactiveListener(): Unit =
    KafkaContext.run("ReactiveProductListenerTest", earliest) { _ =>
      for partition <- 0 to 1 do
        KafkaContext.awaitLog[reactive.ProductListener](s"Got Product - Shoe $partition by Nike") {
          KafkaBroker.send("reactive-products", partition, "Nike", s"""{"name":"Shoe $partition","quantity":1}""")
        }
    }

  @Test
  def testTopics(): Unit =
    val names = Map("fun-products" -> "Ball", "awesome-products" -> "Racket", "products-new" -> "Net")
    KafkaContext.run("TopicsProductListenerTest", earliest) { _ =>
      for (topic, name) <- names do
        KafkaContext.awaitLog[topics.ProductListener](s"Got Product - $name by Wilson") {
          KafkaBroker.send(topic, 0, "Wilson", name)
        }
    }

  @Test
  def testSendTo(): Unit =
    KafkaContext.run("SendToProductListenerTest") { _ =>
      for partition <- 0 to 1 do
        KafkaContext.awaitLog[sendto.QuantityListener](s"Got quantity - ${partition + 100} by Adidas") {
          KafkaBroker.send("sendto-products", partition, "Adidas", s"""{"name":"Shoe","quantity":${partition + 100}}""")
        }
    }

  @Test
  def testKafkaScope(): Unit =
    KafkaContext.run("KafkaScopeTest") { ctx =>
      val listener = ctx.getBean(classOf[ScopedListener])
      KafkaBroker.send("scoped", 0, "key", "one")
      KafkaBroker.send("scoped", 0, "key", "two")
      await().atMost(30, SECONDS).until(() => listener.ids.size == 2)
      assertEquals(listener.ids.get(0)._1, listener.ids.get(0)._2)
      assertNotEquals(listener.ids.get(0), listener.ids.get(1))
    }

  private def awaitCommitted(group: String, topic: String, partitions: Int*): Unit =
    await().atMost(30, SECONDS).until { () =>
      val committed = KafkaBroker.committedOffsets(group, topic)
      partitions.forall(partition => committed.get(partition).exists(_.offset > 0))
    }

@Requires(property = "spec.name", value = "KafkaScopeTest")
@KafkaListener(offsetReset = OffsetReset.EARLIEST)
class ScopedListener(metadata: ProductMetadata):

  val ids: CopyOnWriteArrayList[(String, String)] = CopyOnWriteArrayList()

  @Topic(Array("scoped"))
  def receive(message: String): Unit =
    ids.add(metadata.correlationId -> metadata.correlationId)
