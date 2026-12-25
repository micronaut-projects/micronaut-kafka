package io.micronaut.kafka.docs.consumer

import io.micronaut.configuration.kafka.annotation.{KafkaListener, OffsetReset, Topic}
import io.micronaut.context.annotation.Requires
import io.micronaut.kafka.docs.consumer.scope.ProductMetadata
import io.micronaut.kafka.docs.{KafkaBroker, KafkaContext}
import org.apache.kafka.clients.producer.RecordMetadata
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
    val group = s"batch-${UUID.randomUUID()}"
    KafkaContext.run("BatchBookListenerTest", earliest, "micronaut.application.name" -> group) { _ =>
      awaitBothMethods(group, "all-the-books")
      for partition <- 0 to 2 do
        KafkaContext.awaitLog[batch.BookListener](s"Got Book = Volume $partition") {
          KafkaBroker.send("all-the-books", partition, "key", s"""{"title":"Volume $partition"}""")
        }
    }

  @Test
  def testBatchAcknowledgement(): Unit =
    val group = s"batch-ack-${UUID.randomUUID()}"
    KafkaContext.run("BatchAckSpec", "micronaut.application.name" -> group) { _ =>
      val sent = (0 to 2).map(KafkaBroker.send("all-the-books", _, "key", """{"title":"The Stand"}"""))
      awaitCommitted(group, sent*)
    }

  @Test
  def testBatchManualCommit(): Unit =
    val group = s"batch-manual-${UUID.randomUUID()}"
    KafkaContext.run("BatchManualAckSpec", "micronaut.application.name" -> group) { _ =>
      awaitBothMethods(group, "all-the-books")
      val sent = (0 to 2).map(KafkaBroker.send("all-the-books", _, "key", """{"title":"The Stand"}"""))
      awaitCommitted(group, sent*)
    }

  @Test
  def testAcknowledgement(): Unit =
    val group = s"ack-${UUID.randomUUID()}"
    KafkaContext.run("AckProductListenerTest", "micronaut.application.name" -> group) { _ =>
      val sent = KafkaBroker.send("awesome-products", 0, "Nike", """{"name":"Trainers","quantity":1}""")
      awaitCommitted(group, sent)
    }

  @Test
  def testManualCommit(): Unit =
    val group = s"manual-${UUID.randomUUID()}"
    KafkaContext.run("ManualProductListenerTest", "micronaut.application.name" -> group) { _ =>
      val sent = KafkaBroker.send("awesome-products", 0, "Nike", """{"name":"Trainers","quantity":1}""")
      awaitCommitted(group, sent)
      assertEquals("my metadata", KafkaBroker.committedOffsets(group, "awesome-products")(0).metadata)
    }

  @Test
  def testReactiveListener(): Unit =
    val group = s"reactive-${UUID.randomUUID()}"
    KafkaContext.run("ReactiveProductListenerTest", earliest, "micronaut.application.name" -> group) { _ =>
      awaitBothMethods(group, "reactive-products")
      for partition <- 0 to 1 do
        KafkaContext.awaitLog[reactive.ProductListener](s"Got Product - Shoe $partition by Nike") {
          KafkaBroker.send("reactive-products", partition, "Nike", s"""{"name":"Shoe $partition","quantity":1}""")
        }
    }

  @Test
  def testTopics(): Unit =
    // other tests read the products of awesome-products as JSON
    val products = Map(
      "fun-products" -> "Ball",
      "awesome-products" -> """{"name":"Racket","quantity":1}""",
      "products-new" -> "Net"
    )
    KafkaContext.run("TopicsProductListenerTest", earliest) { _ =>
      for (topic, product) <- products do
        KafkaContext.awaitLog[topics.ProductListener](s"Got Product - $product by Wilson") {
          KafkaBroker.send(topic, 0, "Wilson", product)
        }
    }

  @Test
  def testCommonSupertype(): Unit =
    KafkaContext.run("FavoriteEventListenerTest", earliest) { _ =>
      for (event, message) <- Map("saved" -> "Ann saved Ball", "deleted" -> "Ann deleted Ball") do
        KafkaContext.awaitLog[topics.FavoriteEventListener](message) {
          KafkaBroker.send("favorites-events", 0, "Ann", s"""{"type":"$event","product":"Ball"}""")
        }
    }

  @Test
  def testSendTo(): Unit =
    val group = s"sendto-${UUID.randomUUID()}"
    KafkaContext.run("SendToProductListenerTest", "micronaut.application.name" -> group) { _ =>
      awaitBothMethods(group, "sendto-products")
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

  /** Waits until both methods of a listener own a partition, so that each has to handle its own records. */
  private def awaitBothMethods(group: String, topic: String): Unit =
    await().atMost(30, SECONDS).ignoreExceptions().until(() => KafkaBroker.assignedMembers(group, topic) == 2)

  /** Waits until the group has committed these records, which were sent to one topic. */
  private def awaitCommitted(group: String, records: RecordMetadata*): Unit =
    await().atMost(30, SECONDS).until { () =>
      val committed = KafkaBroker.committedOffsets(group, records.head.topic)
      records.forall(record => committed.get(record.partition).exists(_.offset > record.offset))
    }

@Requires(property = "spec.name", value = "KafkaScopeTest")
@KafkaListener(offsetReset = OffsetReset.EARLIEST)
class ScopedListener(metadata: ProductMetadata):

  val ids: CopyOnWriteArrayList[(String, String)] = CopyOnWriteArrayList()

  @Topic(Array("scoped"))
  def receive(message: String): Unit =
    ids.add(metadata.correlationId -> metadata.correlationId)
