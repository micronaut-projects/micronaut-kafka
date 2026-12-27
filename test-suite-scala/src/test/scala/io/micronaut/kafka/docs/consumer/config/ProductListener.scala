package io.micronaut.kafka.docs.consumer.config

// tag::imports[]
import io.micronaut.configuration.kafka.annotation.{KafkaKey, KafkaListener, Topic}
import io.micronaut.context.annotation.{Property, Requires}
import io.micronaut.kafka.docs.Product
import org.apache.kafka.clients.consumer.{ConsumerConfig, ConsumerRecord}
import org.slf4j.LoggerFactory
// end::imports[]

@Requires(property = "spec.name", value = "ConfigProductListenerTest")
// tag::clazz[]
@KafkaListener(
  groupId = "products",
  pollTimeout = "500ms",
  properties = Array(new Property(name = ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, value = "10000"))
)
class ProductListener {
// end::clazz[]

  private val log = LoggerFactory.getLogger(classOf[ProductListener])

  // tag::method[]
  @Topic(Array("awesome-products"))
  def receive(@KafkaKey brand: String, // <1>
              product: Product, // <2>
              offset: Long, // <3>
              partition: Int, // <4>
              topic: String, // <5>
              timestamp: Long): Unit = // <6>
    log.info("Got Product - {} by {}", product.name, brand)
  // end::method[]

  // tag::consumeRecord[]
  @Topic(Array("awesome-products"))
  def receive(record: ConsumerRecord[String, Product]): Unit = // <1>
    val product = record.value // <2>
    val brand = record.key // <3>
    log.info("Got Product - {} by {}", product.name, brand)
  // end::consumeRecord[]
// tag::clazz[]
}
// end::clazz[]
