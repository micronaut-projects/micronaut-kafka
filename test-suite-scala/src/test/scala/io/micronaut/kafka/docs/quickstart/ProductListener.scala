package io.micronaut.kafka.docs.quickstart

// tag::imports[]
import io.micronaut.configuration.kafka.annotation.{KafkaKey, KafkaListener, OffsetReset, Topic}
import io.micronaut.context.annotation.Requires
import org.slf4j.LoggerFactory
// end::imports[]

@Requires(property = "spec.name", value = "QuickstartTest")
// tag::clazz[]
@KafkaListener(offsetReset = OffsetReset.EARLIEST) // <1>
class ProductListener {

  private val log = LoggerFactory.getLogger(classOf[ProductListener])

  @Topic(Array("my-products")) // <2>
  def receive(@KafkaKey brand: String, name: String): Unit = // <3>
    log.info("Got Product - {} by {}", name, brand)
}
// end::clazz[]
