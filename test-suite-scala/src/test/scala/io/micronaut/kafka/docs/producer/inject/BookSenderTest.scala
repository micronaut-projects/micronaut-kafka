package io.micronaut.kafka.docs.producer.inject

import io.micronaut.context.ApplicationContext
import io.micronaut.testcontainers.kafka.Kafka
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test

// tag::test[]
import scala.jdk.CollectionConverters.*
import scala.util.Using

// end::test[]

class BookSenderTest:

  // tag::test[]
  @Test
  def testBookSender(): Unit =
    val config = Kafka.getProperties.asScala.toMap[String, AnyRef] ++ Map( // <1>
      "kafka.enabled" -> "true",
      "spec.name" -> "BookSenderTest"
    )

    Using.resource(ApplicationContext.run(config.asJava)) { ctx =>
      val bookSender = ctx.getBean(classOf[BookSender]) // <2>
      val book = Book("The Stand")

      val stephenKing = bookSender.send("Stephen King", book)

      assertEquals("books", stephenKing.get.topic)
    }
  // end::test[]
