package io.micronaut.kafka.docs.consumer.batch.ack

import io.micronaut.configuration.kafka.annotation.OffsetReset.EARLIEST
import io.micronaut.configuration.kafka.annotation.OffsetStrategy.DISABLED
import io.micronaut.configuration.kafka.annotation.{KafkaListener, Topic}
import io.micronaut.context.annotation.Requires
import io.micronaut.kafka.docs.consumer.batch.Book
import io.micronaut.messaging.Acknowledgement
import jakarta.inject.Singleton

// tag::method[]
import java.util.List as JList

// end::method[]

@Requires(property = "spec.name", value = "BatchManualAckSpec")
@Singleton
class BookListener:

  // tag::method[]
  @KafkaListener(offsetReset = EARLIEST, offsetStrategy = DISABLED, batch = true) // <1>
  @Topic(Array("all-the-books"))
  def receive(books: JList[Book], acknowledgement: Acknowledgement): Unit = // <2>

    // process the books

    acknowledgement.ack() // <3>
  // end::method[]
