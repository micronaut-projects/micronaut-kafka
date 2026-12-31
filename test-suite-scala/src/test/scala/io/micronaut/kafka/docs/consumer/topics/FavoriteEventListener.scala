package io.micronaut.kafka.docs.consumer.topics

import com.fasterxml.jackson.annotation.{JsonSubTypes, JsonTypeInfo}
import io.micronaut.configuration.kafka.annotation.{KafkaKey, KafkaListener, Topic}
import io.micronaut.context.annotation.Requires
import io.micronaut.serde.annotation.Serdeable
import org.slf4j.LoggerFactory

@Requires(property = "spec.name", value = "FavoriteEventListenerTest")
@KafkaListener
class FavoriteEventListener:

  private val log = LoggerFactory.getLogger(classOf[FavoriteEventListener])

  // tag::commonSupertype[]
  @Topic(Array("favorites-events"))
  def receive(@KafkaKey customerId: String, event: FavoriteEvent): Unit =
    event match
      case FavoriteSaved(product) => log.info("{} saved {}", customerId, product)
      case FavoriteDeleted(product) => log.info("{} deleted {}", customerId, product)
  // end::commonSupertype[]

// tag::commonSupertype[]

// The "type" property of the JSON tells the events apart
@Serdeable
@JsonTypeInfo(use = JsonTypeInfo.Id.NAME, property = "type")
@JsonSubTypes(Array(
  new JsonSubTypes.Type(value = classOf[FavoriteSaved], name = "saved"),
  new JsonSubTypes.Type(value = classOf[FavoriteDeleted], name = "deleted")
))
sealed trait FavoriteEvent

@Serdeable
case class FavoriteSaved(product: String) extends FavoriteEvent

@Serdeable
case class FavoriteDeleted(product: String) extends FavoriteEvent
// end::commonSupertype[]
