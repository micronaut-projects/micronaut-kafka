package io.micronaut.kafka.docs.consumer.sendto

import io.micronaut.configuration.kafka.annotation.{KafkaKey, KafkaListener, OffsetReset, Topic}
import io.micronaut.context.annotation.Requires
import org.slf4j.LoggerFactory

import scala.collection.concurrent.TrieMap

@Requires(property = "spec.name", value = "WordCounterTest")
@KafkaListener(offsetReset = OffsetReset.EARLIEST)
class WordCountListener:

  private val log = LoggerFactory.getLogger(classOf[WordCountListener])

  val wordCount: TrieMap[String, Int] = TrieMap()

  @Topic(Array("my-words-count"))
  def receive(@KafkaKey key: Array[Byte], value: Any): Unit =
    val word = String(key)
    val count = value.asInstanceOf[Int]
    log.info("Got word count - {}: {}", word, count)
    wordCount.put(word, count)
