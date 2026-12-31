package io.micronaut.kafka.docs.streams

// tag::imports[]
import io.micronaut.configuration.kafka.annotation.OffsetReset.EARLIEST
import io.micronaut.configuration.kafka.annotation.{KafkaKey, KafkaListener, Topic}
import io.micronaut.context.annotation.Requires

import scala.collection.concurrent.TrieMap
// end::imports[]

@Requires(property = "spec.name", value = "WordCountStreamTest")
// tag::clazz[]
@KafkaListener(offsetReset = EARLIEST, groupId = "WordCountListener")
class WordCountListener {

  private val counts = TrieMap[String, Long]()

  @Topic(Array("streams-wordcount-output"))
  def count(@KafkaKey word: String, count: Long): Unit =
    counts.put(word, count)

  def getCount(word: String): Long = counts.getOrElse(word, 0L)

  def wordCounts: Map[String, Long] = counts.toMap
}
// end::clazz[]
