package io.micronaut.kafka.docs.producer.inject

// tag::imports[]
import io.micronaut.configuration.kafka.annotation.KafkaClient
import io.micronaut.context.annotation.Requires
import jakarta.inject.Singleton
import org.apache.kafka.clients.producer.{Producer, ProducerRecord, RecordMetadata}

import java.util.concurrent.Future
// end::imports[]

@Requires(property = "spec.name", value = "BookSenderTest")
// tag::clazz[]
@Singleton
class BookSender(@KafkaClient("book-producer") kafkaProducer: Producer[String, Book]) { // <1>

  def send(author: String, book: Book): Future[RecordMetadata] =
    kafkaProducer.send(ProducerRecord("books", author, book)) // <2>
}
// end::clazz[]
