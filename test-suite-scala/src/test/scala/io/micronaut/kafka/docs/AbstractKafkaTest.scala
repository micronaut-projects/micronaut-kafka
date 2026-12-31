package io.micronaut.kafka.docs

import io.micronaut.kafka.docs.AbstractKafkaTest.MyKafka
import io.micronaut.test.support.TestPropertyProvider
import org.testcontainers.kafka.KafkaContainer

import java.util.Map as JMap

/**
 * See [[https://www.testcontainers.org/test_framework_integration/manual_lifecycle_control/#singleton-containers Singleton containers]].
 */
abstract class AbstractKafkaTest extends TestPropertyProvider:

  override def getProperties: JMap[String, String] =
    if !MyKafka.isRunning then MyKafka.start()
    JMap.of("kafka.bootstrap.servers", MyKafka.getBootstrapServers)

object AbstractKafkaTest:

  val MyKafka = KafkaContainer("apache/kafka:4.2.0")
