package io.micronaut.kafka.docs.consumer.topics

import com.fasterxml.jackson.annotation.JsonSubTypes
import com.fasterxml.jackson.annotation.JsonTypeInfo
import io.micronaut.configuration.kafka.annotation.KafkaKey
import io.micronaut.configuration.kafka.annotation.KafkaListener
import io.micronaut.configuration.kafka.annotation.Topic
import io.micronaut.context.annotation.Requires
import io.micronaut.serde.annotation.Serdeable

@Requires(property = "spec.name", value = "FavoriteEventListenerTest")
@KafkaListener
class FavoriteEventListener {

    // tag::commonSupertype[]
    @Topic("favorites-events")
    fun receive(@KafkaKey customerId: String, event: FavoriteEvent) {
        when (event) {
            is FavoriteSaved -> {
                // process the save event for this customer
            }
            is FavoriteDeleted -> {
                // process the delete event for this customer
            }
        }
    }
    // end::commonSupertype[]
}

// tag::commonSupertype[]

// The "type" property of the JSON tells the events apart
@Serdeable
@JsonTypeInfo(use = JsonTypeInfo.Id.NAME, property = "type")
@JsonSubTypes(
    JsonSubTypes.Type(value = FavoriteSaved::class, name = "saved"),
    JsonSubTypes.Type(value = FavoriteDeleted::class, name = "deleted")
)
sealed interface FavoriteEvent

@Serdeable
data class FavoriteSaved(val product: String) : FavoriteEvent

@Serdeable
data class FavoriteDeleted(val product: String) : FavoriteEvent
// end::commonSupertype[]
