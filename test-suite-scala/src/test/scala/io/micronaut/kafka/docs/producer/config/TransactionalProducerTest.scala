package io.micronaut.kafka.docs.producer.config

import org.apache.kafka.clients.producer.MockProducer
import org.apache.kafka.common.KafkaException
import org.apache.kafka.common.errors.{InterruptException, TimeoutException}
import org.apache.kafka.common.serialization.StringSerializer
import org.junit.jupiter.api.Assertions.{assertEquals, assertFalse, assertSame, assertThrows, assertTrue}
import org.junit.jupiter.api.{BeforeEach, Test}

class TransactionalProducerTest:

  private val kafka = MockProducer[String, String](true, null, StringSerializer(), StringSerializer())
  private val producer = TransactionalProducer(kafka)

  @BeforeEach
  def initTransactions(): Unit = kafka.initTransactions()

  @Test
  def testCommit(): Unit =
    producer.send("hello")

    assertTrue(kafka.transactionCommitted)
    assertEquals("hello", kafka.history.get(0).value)

  @Test
  def testFailedCommitIsAbortedAndReported(): Unit =
    val failure = KafkaException("commit failed")
    kafka.commitTransactionException = failure

    assertSame(failure, assertThrows(classOf[KafkaException], () => producer.send("hello")))
    assertTrue(kafka.transactionAborted)
    assertTrue(kafka.history.isEmpty)

  @Test
  def testFailedAbortDoesNotHideTheFailedCommit(): Unit =
    val failure = KafkaException("commit failed")
    val abortFailure = KafkaException("abort failed")
    kafka.commitTransactionException = failure
    kafka.abortTransactionException = abortFailure

    assertSame(failure, assertThrows(classOf[KafkaException], () => producer.send("hello")))
    assertSame(abortFailure, failure.getSuppressed.head)

  @Test
  def testCommitIsTriedAgainAfterATimeout(): Unit =
    val slowKafka = SlowProducer()
    slowKafka.initTransactions()

    TransactionalProducer(slowKafka).send("hello")

    assertTrue(slowKafka.transactionCommitted)
    assertFalse(slowKafka.closed)

  @Test
  def testUnknownCommitIsNotAborted(): Unit =
    val failure = TimeoutException("commit timed out")
    kafka.commitTransactionException = failure

    assertSame(failure, assertThrows(classOf[TimeoutException], () => producer.send("hello")))
    assertFalse(kafka.transactionAborted)
    assertTrue(kafka.closed)

  @Test
  def testFailedCloseDoesNotHideTheFailedCommit(): Unit =
    val failure = TimeoutException("commit timed out")
    val closeFailure = KafkaException("close failed")
    kafka.commitTransactionException = failure
    kafka.closeException = closeFailure

    assertSame(failure, assertThrows(classOf[TimeoutException], () => producer.send("hello")))
    assertSame(closeFailure, failure.getSuppressed.head)

  @Test
  def testProducerCanBeUsedAgainAfterAFailedSend(): Unit =
    val failure = TimeoutException("no metadata")
    kafka.sendException = failure

    assertSame(failure, assertThrows(classOf[TimeoutException], () => producer.send("hello")))
    assertTrue(kafka.transactionAborted)
    assertFalse(kafka.closed)

    kafka.sendException = null
    producer.send("again")
    assertTrue(kafka.transactionCommitted)
    assertEquals("again", kafka.history.get(0).value)

  @Test
  def testInterruptedCommitIsNotAborted(): Unit =
    kafka.commitTransactionException = InterruptException("commit interrupted")

    assertThrows(classOf[InterruptException], () => producer.send("hello"))
    assertTrue(Thread.interrupted())
    assertFalse(kafka.transactionAborted)
    assertTrue(kafka.closed)

/** The first commit times out. */
class SlowProducer extends MockProducer[String, String](true, null, StringSerializer(), StringSerializer()):

  private var timedOut = false

  override def commitTransaction(): Unit =
    if !timedOut then
      timedOut = true
      throw TimeoutException("commit timed out")
    super.commitTransaction()
