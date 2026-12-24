package io.micronaut.kafka.docs.consumer.sendto

import io.micronaut.kafka.docs.KafkaContext
import org.awaitility.Awaitility.await
import org.junit.jupiter.api.Test

import java.util.concurrent.TimeUnit.SECONDS

class WordCounterTest:

  @Test
  def testWordCounter(): Unit =
    KafkaContext.run("WordCounterTest", "kafka.streams.enabled" -> "false") { ctx =>
      ctx.getBean(classOf[WordCounterClient]).send("test to test for words")

      val listener = ctx.getBean(classOf[WordCountListener])
      await().atMost(10, SECONDS).until(() =>
        listener.wordCount.toMap == Map("test" -> 2, "to" -> 1, "for" -> 1, "words" -> 1)
      )
    }
