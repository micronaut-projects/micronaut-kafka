package io.micronaut.kafka.docs

import io.micronaut.testcontainers.kafka.Kafka
import org.apache.kafka.clients.admin.{AdminClient, NewTopic}
import org.apache.kafka.clients.consumer.{ConsumerRecord, KafkaConsumer, OffsetAndMetadata}
import org.apache.kafka.clients.producer.{KafkaProducer, ProducerRecord, RecordMetadata}
import org.apache.kafka.common.serialization.{StringDeserializer, StringSerializer}

import java.time.Duration
import java.util.UUID
import scala.collection.mutable
import scala.jdk.CollectionConverters.*
import scala.util.Using

/** Reads and writes the topics of the examples with the plain Kafka clients. */
object KafkaBroker:

  private def bootstrap = Map[String, AnyRef]("bootstrap.servers" -> Kafka.getProperties.get("kafka.bootstrap.servers"))

  /**
   * The topics of the listeners with several methods. These methods share a consumer group, so each of them receives
   * records only when there are as many partitions as methods.
   */
  private val topics =
    Map("all-the-books" -> 3, "awesome-products" -> 2, "reactive-products" -> 2, "sendto-products" -> 2, "products-new" -> 1)

  /** Creates the topics once, before a listener makes the broker create them with one partition. */
  lazy val createTopics: Unit =
    Using.resource(AdminClient.create(bootstrap.asJava)) { admin =>
      admin.createTopics(topics.map((name, partitions) => NewTopic(name, partitions, 1.toShort)).toList.asJava).all().get
    }

  def send(topic: String, partition: Int, key: String, value: String): RecordMetadata =
    Using.resource(KafkaProducer(bootstrap.asJava, StringSerializer(), StringSerializer())) { producer =>
      producer.send(ProducerRecord(topic, partition, key, value)).get
    }

  /** Reads the topic from the start until there are as many records that match. */
  def read(count: Int, topic: String)(matches: ConsumerRecord[String, String] => Boolean): List[ConsumerRecord[String, String]] =
    val properties = bootstrap ++ Map(
      "group.id" -> UUID.randomUUID().toString, "auto.offset.reset" -> "earliest", "isolation.level" -> "read_committed"
    )
    Using.resource(KafkaConsumer(properties.asJava, StringDeserializer(), StringDeserializer())) { consumer =>
      consumer.subscribe(java.util.List.of(topic))
      val records = mutable.ListBuffer[ConsumerRecord[String, String]]()
      val deadline = System.nanoTime + Duration.ofSeconds(30).toNanos
      while records.size < count && System.nanoTime < deadline do
        records ++= consumer.poll(Duration.ofMillis(200)).asScala.filter(matches)
      records.toList
    }

  /** How many partitions a topic has on the broker. */
  def partitions(topic: String): Int =
    Using.resource(AdminClient.create(bootstrap.asJava)) { admin =>
      admin.describeTopics(java.util.List.of(topic)).allTopicNames().get.get(topic).partitions.size
    }

  /** How many consumers of a group have at least one partition of the topic. */
  def assignedMembers(group: String, topic: String): Int =
    Using.resource(AdminClient.create(bootstrap.asJava)) { admin =>
      admin.describeConsumerGroups(java.util.List.of(group)).all().get.get(group).members.asScala
        .count(_.assignment.topicPartitions.asScala.exists(_.topic == topic))
    }

  /** The offsets that a consumer group has committed, by partition. */
  def committedOffsets(group: String, topic: String): Map[Int, OffsetAndMetadata] =
    Using.resource(AdminClient.create(bootstrap.asJava)) { admin =>
      admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata.get.asScala
        .collect { case (partition, offset) if partition.topic == topic => partition.partition -> offset }.toMap
    }
