package io.micronaut.kafka.docs.producer

import io.micronaut.kafka.docs.consumer.batch.{Book as BatchBook, BookClient as BatchClient}
import io.micronaut.kafka.docs.producer.config.TransactionalProducer
import io.micronaut.kafka.docs.producer.methods.{Book, BookClient, ProductClient}
import io.micronaut.kafka.docs.{KafkaBroker, KafkaContext}
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.common.header.Header
import org.apache.kafka.common.header.internals.{RecordHeader, RecordHeaders}
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test
import reactor.core.publisher.{Flux, Mono}

import scala.jdk.CollectionConverters.*

/** Runs the producers of the guide that no other test runs. */
class ProducerExamplesTest:

  @Test
  def testProducerMethods(): Unit =
    KafkaContext.run("ProducerMethodsTest") { ctx =>
      val products = ctx.getBean(classOf[ProductClient])
      products.sendProduct("Wilson", "Racket")
      products.sendProduct("Wilson", "Ball", "yellow")
      val sent = KafkaBroker.read(2, "my-products")(_.key == "Wilson")
      assertEquals(Set("Racket" -> None, "Ball" -> Some("yellow")), sent.map(r => r.value -> header(r, "My-Header")).toSet)
      assertEquals(Set("Wilson"), sent.map(_.key).toSet)

      val color = RecordHeader("Color", "red".getBytes)
      products.sendBicycle("Trek", "Collection", java.util.List.of[Header](color))
      products.sendBicycle("Trek", "Headers", RecordHeaders(Array[Header](color)))
      val bicycles = KafkaBroker.read(2, "my-bicycles")(_.key == "Trek")
      assertEquals(Set("Collection" -> Some("red"), "Headers" -> Some("red")), bicycles.map(r => r.value -> header(r, "Color")).toSet)

      val books = ctx.getBean(classOf[BookClient])
      assertEquals(Book("The Stand"), books.sendBook("Stephen King", Mono.just(Book("The Stand"))).block())
      val metadata = books.sendBooks("Stephen King", Flux.just(Book("It"), Book("Misery"))).collectList().block()
      assertEquals(2, metadata.size)
      assertEquals(titles("The Stand", "It", "Misery"), KafkaBroker.read(3, "my-books")(_.key == "Stephen King").map(_.value).toSet)
    }

  @Test
  def testBatches(): Unit =
    KafkaContext.run("BatchBookListenerTest") { ctx =>
      val books = ctx.getBean(classOf[BatchClient])
      books.sendList(List(BatchBook("Batch 1"), BatchBook("Batch 2")).asJava)
      books.sendBooks(Array(BatchBook("Batch 3"), BatchBook("Batch 4")))
      assertEquals(2, books.send(List(BatchBook("Batch 5"), BatchBook("Batch 6")).asJava).collectList().block().size)
      assertEquals(2, books.send(Flux.just(BatchBook("Batch 7"), BatchBook("Batch 8"))).collectList().block().size)

      // BookSenderTest writes to the same topic
      val sent = KafkaBroker.read(8, "books")(_.value.contains("Batch")).map(_.value)
      assertEquals((1 to 8).map(i => s"""{"title":"Batch $i"}""").toSet, sent.toSet)
    }

  @Test
  def testTransactionalProducer(): Unit =
    KafkaContext.run("TransactionalProducerTest") { ctx =>
      ctx.getBean(classOf[TransactionalProducer]).send("committed")
      assertEquals(List("committed"), KafkaBroker.read(1, "messages")(_ => true).map(_.value))
    }

  private def titles(names: String*) = names.map(name => s"""{"title":"$name"}""").toSet

  private def header(record: ConsumerRecord[String, String], name: String): Option[String] =
    Option(record.headers.lastHeader(name)).map(h => String(h.value))
