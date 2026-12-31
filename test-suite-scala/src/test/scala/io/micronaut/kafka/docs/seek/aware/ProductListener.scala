package io.micronaut.kafka.docs.seek.aware

import io.micronaut.configuration.kafka.ConsumerSeekAware
import io.micronaut.configuration.kafka.annotation.{KafkaListener, Topic}
import io.micronaut.configuration.kafka.seek.{KafkaSeekOperation, KafkaSeeker}
import io.micronaut.context.annotation.Requires
import io.micronaut.kafka.docs.Product
import org.apache.kafka.common.TopicPartition

import java.util.Collection as JCollection
import java.util.concurrent.CopyOnWriteArrayList
import scala.jdk.CollectionConverters.*

@KafkaListener
@Requires(property = "spec.name", value = "ConsumerSeekAwareTest")
class ProductListener(config: ProductListenerConfiguration) extends ConsumerSeekAware: // <1>

  val processed: CopyOnWriteArrayList[Product] = CopyOnWriteArrayList()

  @Topic(Array("wonderful-products"))
  def receive(product: Product): Unit =
    processed.add(product)

  override def onPartitionsRevoked(partitions: JCollection[TopicPartition]): Unit = // <2>
    // save offsets here
    ()

  override def onPartitionsAssigned(partitions: JCollection[TopicPartition], seeker: KafkaSeeker): Unit = // <3>
    // seek to offset here
    for partition <- partitions.asScala do
      seeker.perform(KafkaSeekOperation.seek(partition, 1))
