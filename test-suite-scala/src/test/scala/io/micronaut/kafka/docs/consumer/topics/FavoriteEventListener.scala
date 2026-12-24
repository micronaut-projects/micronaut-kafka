package io.micronaut.kafka.docs.consumer.topics

import io.micronaut.configuration.kafka.annotation.{KafkaKey, KafkaListener, Topic}
import io.micronaut.context.annotation.Requires
import io.micronaut.serde.annotation.Serdeable

@Requires(property = "spec.name", value = "FavoriteEventListenerTest")
@KafkaListener
class FavoriteEventListener:

  // tag::commonSupertype[]
  @Topic(Array("favorites-events"))
  def receive(@KafkaKey customerId: String, event: FavoriteEvent): Unit =
    event match
      case FavoriteSaved() => // process the save event for this customer
      case FavoriteDeleted() => // process the delete event for this customer
  // end::commonSupertype[]

sealed trait FavoriteEvent

case class FavoriteSaved() extends FavoriteEvent

case class FavoriteDeleted() extends FavoriteEvent
