package io.micronaut.kafka.docs.consumer.batch.manual

import io.micronaut.configuration.kafka.annotation.OffsetReset.EARLIEST
import io.micronaut.configuration.kafka.annotation.OffsetStrategy.DISABLED
import io.micronaut.configuration.kafka.annotation.{KafkaListener, Topic}
import io.micronaut.context.annotation.Requires
import io.micronaut.kafka.docs.consumer.batch.Book
import jakarta.inject.Singleton
import org.apache.kafka.clients.consumer.{Consumer, ConsumerRecord, ConsumerRecords, OffsetAndMetadata}
import org.apache.kafka.common.TopicPartition

// tag::method[]
import java.util.List as JList
// end::method[]
// tag::method[]
// tag::consumerRecords[]
import scala.jdk.CollectionConverters.*

// end::consumerRecords[]
// end::method[]

@Requires(property = "spec.name", value = "BatchManualAckSpec")
@Singleton
class BookListener:

  // tag::method[]
  @KafkaListener(offsetReset = EARLIEST, offsetStrategy = DISABLED, batch = true) // <1>
  @Topic(Array("all-the-books"))
  def receive(records: JList[ConsumerRecord[String, Book]], kafkaConsumer: Consumer[?, ?]): Unit = // <2>
    for record <- records.asScala do // <3>

      // process the book
      val book = record.value

      // commit offsets
      val topic = record.topic
      val partition = record.partition
      val offset = record.offset // <4>

      kafkaConsumer.commitSync(Map( // <5>
        TopicPartition(topic, partition) -> OffsetAndMetadata(offset + 1, "my metadata")
      ).asJava)
  // end::method[]

  // tag::consumerRecords[]
  @KafkaListener(offsetReset = EARLIEST, offsetStrategy = DISABLED, batch = true) // <1>
  @Topic(Array("all-the-books"))
  def receiveConsumerRecords(consumerRecords: ConsumerRecords[String, Book], kafkaConsumer: Consumer[?, ?]): Unit = // <2>
    for partition <- consumerRecords.partitions.asScala do // <3>
      var offset = Long.MinValue
      // process partition records
      for record <- consumerRecords.records(partition).asScala do // <4>
        // process the book
        val book = record.value
        // keep last offset
        offset = record.offset // <5>

      // commit partition offset
      kafkaConsumer.commitSync(Map( // <6>
        partition -> OffsetAndMetadata(offset + 1, "my metadata")
      ).asJava)
  // end::consumerRecords[]
