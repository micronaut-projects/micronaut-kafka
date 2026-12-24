package io.micronaut.kafka.docs.consumer.offsets.manual

// tag::imports[]
import io.micronaut.configuration.kafka.annotation.OffsetReset.EARLIEST
import io.micronaut.configuration.kafka.annotation.OffsetStrategy.DISABLED
import io.micronaut.configuration.kafka.annotation.{KafkaListener, Topic}
import io.micronaut.context.annotation.Requires
import io.micronaut.kafka.docs.Product
import org.apache.kafka.clients.consumer.{Consumer, OffsetAndMetadata}
import org.apache.kafka.common.TopicPartition

import scala.jdk.CollectionConverters.*
// end::imports[]

@Requires(property = "spec.name", value = "ManualProductListenerTest")
// tag::clazz[]
@KafkaListener(offsetReset = EARLIEST, offsetStrategy = DISABLED) // <1>
class ProductListener {

  @Topic(Array("awesome-products"))
  def receive(product: Product, offset: Long, partition: Int, topic: String, kafkaConsumer: Consumer[?, ?]): Unit = // <2>

    // process product record

    // commit offsets
    kafkaConsumer.commitSync(Map( // <3>
      TopicPartition(topic, partition) -> OffsetAndMetadata(offset + 1, "my metadata")
    ).asJava)
}
// end::clazz[]
