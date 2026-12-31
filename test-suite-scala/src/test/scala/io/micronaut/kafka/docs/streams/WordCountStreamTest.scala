package io.micronaut.kafka.docs.streams

import io.micronaut.kafka.docs.KafkaContext
import org.apache.kafka.streams.KafkaStreams
import org.apache.kafka.streams.KafkaStreams.State
import org.awaitility.Awaitility.await
import org.junit.jupiter.api.Assertions.{assertEquals, assertTrue}
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir

import java.nio.file.Path
import java.util.UUID
import java.util.concurrent.TimeUnit.SECONDS
import scala.jdk.CollectionConverters.*

class WordCountStreamTest:

  @Test
  def testWordCounter(@TempDir stateDir: Path): Unit =
    val suffix = UUID.randomUUID()
    KafkaContext.run(
      "WordCountStreamTest",
      "micronaut.application.name" -> "test-suite-scala-word-count-stream",
      "kafka.streams.default.application.id" -> s"test-suite-scala-word-count-stream-$suffix",
      "kafka.streams.default.state.dir" -> stateDir.toString,
      "kafka.streams.my-stream.application.id" -> s"test-suite-scala-my-stream-$suffix",
      "kafka.streams.my-stream.start-kafka-streams" -> "false",
      "kafka.streams.my-other-stream.application.id" -> s"test-suite-scala-my-other-stream-$suffix",
      "kafka.streams.my-other-stream.start-kafka-streams" -> "false"
    ) { ctx =>
      await().atMost(30, SECONDS).until { () =>
        val states = ctx.getBeansOfType(classOf[KafkaStreams]).asScala.map(_.state)
        states.size == 3 && states.count(_.isRunningOrRebalancing) == 1 && states.count(_ == State.CREATED) == 2
      }

      ctx.getBean(classOf[WordCountClient]).publishSentence("test to test for words")

      val listener = ctx.getBean(classOf[WordCountListener])
      val expected = Map("test" -> 2L, "to" -> 1L, "for" -> 1L, "words" -> 1L)
      await().atMost(30, SECONDS).until(() => listener.wordCounts == expected)
      assertEquals(2L, listener.getCount("test"))

      val queries = ctx.getBean(classOf[InteractiveQueryServiceExample])
      assertEquals(2L, queries.getWordCount("word-count-store-scala", "test"))
      assertEquals(0L, queries.getWordCount("word-count-store-scala", "missing"))
      assertTrue(queries.getBytes("missing-store", "test").isEmpty)
    }
