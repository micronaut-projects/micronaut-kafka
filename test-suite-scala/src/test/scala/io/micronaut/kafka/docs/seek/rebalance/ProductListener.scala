package io.micronaut.kafka.docs.seek.rebalance

import io.micronaut.configuration.kafka.ConsumerAware
import io.micronaut.configuration.kafka.annotation.{KafkaListener, OffsetReset, Topic}
import io.micronaut.context.annotation.Requires
import io.micronaut.kafka.docs.Product
import org.apache.kafka.clients.consumer.{Consumer, ConsumerRebalanceListener}
import org.apache.kafka.common.TopicPartition

import java.util.Collection as JCollection
import java.util.concurrent.CopyOnWriteArrayList
import scala.compiletime.uninitialized
import scala.jdk.CollectionConverters.*

@KafkaListener(offsetReset = OffsetReset.EARLIEST)
@Requires(property = "spec.name", value = "ConsumerRebalanceListenerTest")
class ProductListener(config: ProductListenerConfiguration)
  extends ConsumerRebalanceListener, ConsumerAware[Any, Any]:

  val processed: CopyOnWriteArrayList[Product] = CopyOnWriteArrayList()

  private var consumer: Consumer[Any, Any] = uninitialized

  override def setKafkaConsumer(consumer: Consumer[Any, Any]): Unit = // <1>
    this.consumer = consumer

  @Topic(Array("fantastic-products"))
  def receive(product: Product): Unit =
    processed.add(product)

  override def onPartitionsRevoked(partitions: JCollection[TopicPartition]): Unit = // <2>
    // save offsets here
    ()

  override def onPartitionsAssigned(partitions: JCollection[TopicPartition]): Unit = // <3>
    // seek to offset here
    for partition <- partitions.asScala do
      consumer.seek(partition, 1)
