package io.micronaut.kafka.docs.producer.config

import io.micronaut.configuration.kafka.{DefaultProducerFactory, ProducerFactory, TransactionalProducerRegistry}
import io.micronaut.context.ApplicationContext
import io.micronaut.context.annotation.{Replaces, Requires}
import io.micronaut.core.`type`.Argument
import jakarta.inject.Singleton
import org.apache.kafka.clients.producer.{MockProducer, Producer}
import org.apache.kafka.common.KafkaException
import org.apache.kafka.common.errors.{InterruptException, ProducerFencedException, TimeoutException}
import org.apache.kafka.common.serialization.{Serializer, StringSerializer}
import org.junit.jupiter.api.Assertions.{assertEquals, assertFalse, assertSame, assertThrows, assertTrue}
import org.junit.jupiter.api.{AfterEach, Test}

import java.util.Properties
import scala.collection.mutable.ListBuffer
import scala.jdk.CollectionConverters.*

class TransactionalProducerTest:

  private val context = ApplicationContext.run(java.util.Map.of[String, Object](
    "kafka.enabled", "true", "spec.name", "TransactionalProducerTest", "mock.producers", "true"))
  private val created = context.getBean(classOf[MockProducerFactory]).created
  private val producer = context.getBean(classOf[TransactionalProducer])

  @AfterEach
  def close(): Unit = context.close()

  @Test
  def testFailedSendRetiresTheProducer(): Unit =
    producer.send("first")
    val failure = KafkaException("send failed")
    created(0).sendException = failure

    assertSame(failure, assertThrows(classOf[KafkaException], () => producer.send("lost")))
    assertTrue(created(0).closed)

    producer.send("second")
    assertEquals(List("first"), committed(0))
    assertEquals(List("second"), committed(1))

  @Test
  def testFencedProducerIsRetired(): Unit =
    producer.send("first")
    created(0).fenceProducer()

    assertThrows(classOf[ProducerFencedException], () => producer.send("lost"))

    producer.send("second")
    assertEquals(List("second"), committed(1))

  @Test
  def testFailedCommitRetiresTheProducer(): Unit =
    producer.send("first")
    val failures = List(KafkaException("commit failed"), TimeoutException("commit timed out"))

    for (failure, i) <- failures.zipWithIndex do
      created(i).commitTransactionException = failure

      assertSame(failure, assertThrows(classOf[KafkaException], () => producer.send("lost")))
      assertFalse(created(i).transactionAborted)
      assertTrue(created(i).closed)

      producer.send("next")
      assertEquals(List("next"), committed(i + 1))

  @Test
  def testInterruptedCommitRetiresTheProducer(): Unit =
    producer.send("first")
    val failure = InterruptException("commit interrupted") // interrupts this thread
    created(0).commitTransactionException = failure

    try assertSame(failure, assertThrows(classOf[InterruptException], () => producer.send("lost")))
    finally assertTrue(Thread.interrupted())
    assertFalse(created(0).transactionAborted)
    assertTrue(created(0).closed)

    producer.send("second")
    assertEquals(List("second"), committed(1))

  @Test
  def testFailedCloseDoesNotHideTheFailedCommit(): Unit =
    val kafka = MockProducer[String, String](true, null, StringSerializer(), StringSerializer())
    kafka.initTransactions()
    val failure = KafkaException("commit failed")
    val closeFailure = KafkaException("close failed")
    kafka.commitTransactionException = failure
    kafka.closeException = closeFailure
    val registry = SingleProducerRegistry(kafka)

    assertSame(failure, assertThrows(classOf[KafkaException], () => TransactionalProducer(registry).send("hello")))
    assertSame(closeFailure, failure.getSuppressed.head)
    assertEquals(List(kafka), registry.retired.toList)

  private def committed(index: Int): List[Any] = created(index).history.asScala.map(_.value).toList

@Requires(property = "mock.producers")
@Singleton
@Replaces(classOf[DefaultProducerFactory])
class MockProducerFactory extends ProducerFactory:

  val created: ListBuffer[MockProducer[?, ?]] = ListBuffer()

  override def createProducer[K, V](config: Properties, ks: Serializer[K], vs: Serializer[V]): Producer[K, V] =
    val producer = MockProducer[K, V](true, null, ks, vs)
    created += producer
    producer

class SingleProducerRegistry(producer: Producer[?, ?]) extends TransactionalProducerRegistry:

  val retired: ListBuffer[Producer[?, ?]] = ListBuffer()

  override def getTransactionalProducer[K, V](clientId: String, transactionalId: String, keyType: Argument[K], valueType: Argument[V]): Producer[K, V] =
    producer.asInstanceOf[Producer[K, V]]

  override def close(producer: Producer[?, ?]): Unit = retired += producer
