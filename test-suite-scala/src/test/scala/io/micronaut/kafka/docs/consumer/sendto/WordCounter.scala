package io.micronaut.kafka.docs.consumer.sendto

import io.micronaut.configuration.kafka.KafkaMessage
import io.micronaut.configuration.kafka.annotation.{KafkaListener, OffsetReset, OffsetStrategy, Topic}
import io.micronaut.context.annotation.Requires
import io.micronaut.messaging.annotation.SendTo
import org.apache.kafka.common.IsolationLevel

// tag::transactional[]
import scala.jdk.CollectionConverters.*

// end::transactional[]

@Requires(property = "spec.name", value = "WordCounterTest")
// tag::transactional[]
@KafkaListener(
  offsetReset = OffsetReset.EARLIEST,
  producerClientId = "word-counter-producer", // <1>
  producerTransactionalId = "tx-word-counter-id", // <2>
  offsetStrategy = OffsetStrategy.SEND_TO_TRANSACTION, // <3>
  isolation = IsolationLevel.READ_COMMITTED // <4>
)
class WordCounter {

  @Topic(Array("tx-incoming-strings"))
  @SendTo(Array("my-words-count"))
  def wordsCounter(string: String): java.util.List[KafkaMessage[Array[Byte], Int]] =
    string.split("\\s+").toList
      .groupMapReduce(identity)(_ => 1)(_ + _)
      .map((word, count) => KafkaMessage.Builder.withBody[Array[Byte], Int](count).key(word.getBytes).build())
      .toList
      .asJava
}
// end::transactional[]
