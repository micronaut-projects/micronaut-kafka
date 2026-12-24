package io.micronaut.kafka.docs.consumer.batch.ack

import io.micronaut.configuration.kafka.annotation.OffsetReset.EARLIEST
import io.micronaut.configuration.kafka.annotation.OffsetStrategy.DISABLED
import io.micronaut.configuration.kafka.annotation.{KafkaListener, Topic}
import io.micronaut.context.annotation.Requires
import io.micronaut.kafka.docs.consumer.batch.Book
import io.micronaut.messaging.Acknowledgement

@Requires(property = "spec.name", value = "BatchManualAckSpec")
class BookListener:

  // tag::method[]
  @KafkaListener(offsetReset = EARLIEST, offsetStrategy = DISABLED, batch = true) // <1>
  @Topic(Array("all-the-books"))
  def receive(books: List[Book], acknowledgement: Acknowledgement): Unit = // <2>

    // process the books

    acknowledgement.ack() // <3>
  // end::method[]
