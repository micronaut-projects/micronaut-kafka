package io.micronaut.kafka.docs.admin

import io.micronaut.configuration.kafka.admin.KafkaNewTopics
import io.micronaut.kafka.docs.{KafkaBroker, KafkaContext}
import org.awaitility.Awaitility.await
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test

import java.util.concurrent.TimeUnit.SECONDS

class MyTopicFactoryTest:

  @Test
  def testNewTopics(): Unit =
    KafkaContext.run("MyTopicFactoryTest") { ctx =>
      val newTopics = ctx.getBean(classOf[KafkaNewTopics])
      await().atMost(5, SECONDS).until(() => areNewTopicsDone(newTopics))
      newTopics.getResult.all().get
      await().atMost(30, SECONDS).ignoreExceptions().untilAsserted { () =>
        assertEquals(1, KafkaBroker.partitions("my-new-topic-1"))
        assertEquals(2, KafkaBroker.partitions("my-new-topic-2"))
      }
    }

  // tag::result[]
  def areNewTopicsDone(newTopics: KafkaNewTopics): Boolean =
    newTopics.getResult.all().isDone
  // end::result[]
