package io.micronaut.kafka.docs.admin

import io.micronaut.configuration.kafka.admin.KafkaNewTopics
import io.micronaut.kafka.docs.KafkaContext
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
      assertEquals(1, newTopics.getResult.numPartitions("my-new-topic-1").get)
      assertEquals(2, newTopics.getResult.numPartitions("my-new-topic-2").get)
    }

  // tag::result[]
  def areNewTopicsDone(newTopics: KafkaNewTopics): Boolean =
    newTopics.getResult.all().isDone
  // end::result[]
