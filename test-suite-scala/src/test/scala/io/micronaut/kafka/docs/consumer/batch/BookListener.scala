package io.micronaut.kafka.docs.consumer.batch

// tag::imports[]
import io.micronaut.configuration.kafka.annotation.{KafkaListener, Topic}
import io.micronaut.context.annotation.Requires
import org.slf4j.LoggerFactory
import reactor.core.publisher.Flux

import java.util.List as JList
import scala.jdk.CollectionConverters.*
// end::imports[]

@Requires(property = "spec.name", value = "BatchBookListenerTest")
// tag::clazz[]
@KafkaListener(batch = true) // <1>
class BookListener {
// end::clazz[]

  private val log = LoggerFactory.getLogger(classOf[BookListener])

  // tag::method[]
  @Topic(Array("all-the-books"))
  def receiveList(books: JList[Book]): Unit = // <2>
    for book <- books.asScala do
      log.info("Got Book = {}", book.title) // <3>
  // end::method[]

  // tag::reactive[]
  @Topic(Array("all-the-books"))
  def receiveFlux(books: Flux[Book]): Flux[Book] =
    books.doOnNext(book => log.info("Got Book = {}", book.title))
  // end::reactive[]

//tag::endclazz[]
}
//end::endclazz[]
