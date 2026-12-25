package io.micronaut.kafka.docs

import ch.qos.logback.classic.Logger
import ch.qos.logback.classic.spi.ILoggingEvent
import ch.qos.logback.core.AppenderBase
import io.micronaut.context.ApplicationContext
import io.micronaut.testcontainers.kafka.Kafka
import org.awaitility.Awaitility.await
import org.slf4j.LoggerFactory

import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.TimeUnit.SECONDS
import scala.jdk.CollectionConverters.*
import scala.reflect.ClassTag
import scala.util.Using

/** Runs one of the examples of the guide against a Kafka broker. */
object KafkaContext:

  def run[T](specName: String, properties: (String, String)*)(test: ApplicationContext => T): T =
    KafkaBroker.createTopics
    val config = Kafka.getProperties.asScala.toMap ++ Map("kafka.enabled" -> "true", "spec.name" -> specName) ++ properties
    Using.resource(ApplicationContext.run(config.asJava.asInstanceOf[java.util.Map[String, AnyRef]]))(test)

  /** Waits until the class has logged the message. */
  def awaitLog[C](message: String)(send: => Unit)(using listener: ClassTag[C]): Unit =
    val messages = CopyOnWriteArrayList[String]()
    val logger = LoggerFactory.getLogger(listener.runtimeClass).asInstanceOf[Logger]
    val appender = new AppenderBase[ILoggingEvent]:
      override def append(event: ILoggingEvent): Unit = messages.add(event.getFormattedMessage)
    appender.start()
    logger.addAppender(appender)
    try
      send
      await().atMost(30, SECONDS).until(() => messages.contains(message))
    finally logger.detachAppender(appender)
