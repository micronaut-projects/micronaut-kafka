package io.micronaut.kafka.docs.seek.ops

import io.micronaut.configuration.kafka.annotation.{KafkaListener, OffsetReset, Topic}
import io.micronaut.configuration.kafka.seek.{KafkaSeekOperation, KafkaSeekOperations}
import io.micronaut.context.annotation.{Property, Requires}
import io.micronaut.kafka.docs.Product
import org.apache.kafka.common.TopicPartition

import java.util.concurrent.CopyOnWriteArrayList

@KafkaListener(
  offsetReset = OffsetReset.EARLIEST,
  properties = Array(new Property(name = "max.poll.records", value = "1"))
)
@Requires(property = "spec.name", value = "KafkaSeekOperationsTest")
class ProductListener(config: ProductListenerConfiguration):

  val processed: CopyOnWriteArrayList[Product] = CopyOnWriteArrayList()

  @Topic(Array("amazing-products"))
  def receive(product: Product, ops: KafkaSeekOperations): Unit = // <1>
    processed.add(product)
    ops.defer(KafkaSeekOperation.seekToEnd(TopicPartition("amazing-products", 0))) // <2>
