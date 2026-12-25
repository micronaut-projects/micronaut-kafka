package io.micronaut.kafka.docs

import io.micronaut.configuration.kafka.annotation.{ErrorStrategy, ErrorStrategyValue, KafkaClient, KafkaListener}
import io.micronaut.context.ApplicationContext
import io.micronaut.core.annotation.AnnotationMetadata
import io.micronaut.kafka.docs.consumer.config.*
import io.micronaut.kafka.docs.consumer.errors.*
import io.micronaut.kafka.docs.consumer.threads.{DynamicThreadsListener, ScalingThreadsListener}
import io.micronaut.kafka.docs.producer.config.{ClientIdClient, RandomTransactionalIdClient, TransactionalClient}
import io.micronaut.kafka.docs.streams.uncaught.{MyException as StreamsException, MyStreamsUncaughtExceptionHandler}
import io.micronaut.messaging.annotation.MessageHeader
import org.apache.kafka.streams.errors.StreamsUncaughtExceptionHandler.StreamThreadExceptionResponse
import org.junit.jupiter.api.Assertions.{assertArrayEquals, assertEquals, assertFalse, assertTrue}
import org.junit.jupiter.api.{AfterEach, Test}

import scala.collection.mutable
import scala.reflect.ClassTag

/** Checks the configuration of the examples that have no methods to call. It needs no broker. */
class ConfigurationExamplesTest:

  private val contexts = mutable.ListBuffer[ApplicationContext]()

  @AfterEach
  def closeContexts(): Unit = contexts.foreach(_.close())

  @Test
  def testConsumerGroups(): Unit =
    for listener <- List(
      annotations[ConsumerGroupListener]("ConfigProductListenerTest"),
      annotations[ConsumerGroupIdListener]("ConfigProductListenerTest"),
      annotations[ConsumerUniqueGroupIdListener]("ConfigProductListenerTest"),
      annotations[ConsumerUniqueGroupIdDeleteOnShutdownListener]("ConfigProductListenerTest"),
      annotations[StrategyProductListener]("StrategyProductListenerTest"),
      annotations[RetryProductListener]("RetryProductListenerTest"),
      annotations[ConditionalRetryListener]("RetryProductListenerTest"),
      annotations[ExceptionProductListener]("ExceptionProductListenerTest"),
      annotations[DynamicThreadsListener]("DynamicThreadsListenerTest"),
      annotations[ScalingThreadsListener]("ScalingThreadsListenerTest")
    ) do assertEquals("myGroup", listener.stringValue(classOf[KafkaListener], "groupId").orElse(""))

    val unique = annotations[ConsumerUniqueGroupIdListener]("ConfigProductListenerTest")
    assertTrue(unique.isTrue(classOf[KafkaListener], "uniqueGroupId"))
    assertFalse(unique.isTrue(classOf[KafkaListener], "uniqueGroupIdDeleteOnShutdown"))
    assertTrue(annotations[ConsumerUniqueGroupIdDeleteOnShutdownListener]("ConfigProductListenerTest")
      .isTrue(classOf[KafkaListener], "uniqueGroupIdDeleteOnShutdown"))

  @Test
  def testThreads(): Unit =
    assertEquals(10, annotations[ScalingThreadsListener]("ScalingThreadsListenerTest")
      .intValue(classOf[KafkaListener], "threads").orElse(0))
    assertEquals("5", annotations[DynamicThreadsListener]("DynamicThreadsListenerTest")
      .stringValue(classOf[KafkaListener], "threadsValue").orElse(""))

  @Test
  def testErrorStrategies(): Unit =
    val strategy = errorStrategy(annotations[StrategyProductListener]("StrategyProductListenerTest"))
    assertEquals(ErrorStrategyValue.RETRY_ON_ERROR, strategy.enumValue(classOf[ErrorStrategyValue]).get)
    assertEquals("50ms", strategy.stringValue("retryDelay").get)
    assertEquals(3, strategy.intValue("retryCount").getAsInt)

    val exceptions = errorStrategy(annotations[ExceptionProductListener]("ExceptionProductListenerTest"))
    assertArrayEquals(
      Array[Object](classOf[MyException], classOf[MySecondException]),
      exceptions.classValues("exceptionTypes").asInstanceOf[Array[Object]]
    )

    val conditional = errorStrategy(annotations[ConditionalRetryListener]("RetryProductListenerTest"))
    assertEquals(ErrorStrategyValue.RETRY_CONDITIONALLY_ON_ERROR, conditional.enumValue(classOf[ErrorStrategyValue]).get)

    val retryTopic = errorStrategy(annotations[RetryTopicProductListener]("RetryTopicProductListenerTest"))
    assertArrayEquals(Array[Object]("-retry-5s", "-retry-30s"), retryTopic.stringValues("retryTopicSuffixes").asInstanceOf[Array[Object]])
    assertEquals("products-dlt", retryTopic.stringValue("dlq").get)

  @Test
  def testClients(): Unit =
    assertEquals("product-client", annotations[ClientIdClient]("ClientIdClientTest").stringValue(classOf[KafkaClient]).get)
    val transactional = annotations[TransactionalClient]("TransactionalClientTest")
    assertEquals("my-client", transactional.stringValue(classOf[KafkaClient]).get)
    assertEquals("my-tx-id", transactional.stringValue(classOf[KafkaClient], "transactionalId").get)
    assertTrue(annotations[RandomTransactionalIdClient]("RandomTransactionalIdClientTest")
      .stringValue(classOf[KafkaClient], "transactionalId").get.startsWith("my-tx-id-"))

    val configured = annotations[producer.config.ProductClient]("ProductClientTest")
    assertEquals(KafkaClient.Acknowledge.ALL, configured.intValue(classOf[KafkaClient], "acks").getAsInt)
    assertEquals(
      "5", configured.getAnnotation(classOf[KafkaClient]).getAnnotations("properties").get(0).stringValue().get
    )

    val header = annotations[producer.headers.ProductClient]("Any").getAnnotationValuesByType(classOf[MessageHeader])
    assertEquals("secret", header.get(0).stringValue().get)

  @Test
  def testUncaughtExceptionHandler(): Unit =
    val handler = MyStreamsUncaughtExceptionHandler()
    assertEquals(StreamThreadExceptionResponse.SHUTDOWN_APPLICATION, handler.handle(IllegalStateException()))
    assertFalse(handler.dangerAvoided)
    assertEquals(StreamThreadExceptionResponse.REPLACE_THREAD, handler.handle(RuntimeException(StreamsException("danger"))))
    assertTrue(handler.dangerAvoided)

  private def errorStrategy(metadata: AnnotationMetadata) =
    metadata.getAnnotation(classOf[KafkaListener]).getAnnotation("errorStrategy", classOf[ErrorStrategy]).get

  private def annotations[T](specName: String)(using bean: ClassTag[T]): AnnotationMetadata =
    val properties = java.util.Map.of[String, AnyRef](
      "spec.name", specName,
      "kafka.enabled", "false",
      "my.thread.count", "5",
      "my.application.token", "secret"
    )
    // Placeholders are resolved when a member is read, so the context stays open until the end of the test
    val ctx = ApplicationContext.run(properties)
    contexts += ctx
    ctx.getBeanDefinition(bean.runtimeClass.asInstanceOf[Class[T]]).getAnnotationMetadata
