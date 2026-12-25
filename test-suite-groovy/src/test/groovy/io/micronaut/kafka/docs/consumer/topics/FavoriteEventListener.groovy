package io.micronaut.kafka.docs.consumer.topics

import com.fasterxml.jackson.annotation.JsonSubTypes
import com.fasterxml.jackson.annotation.JsonTypeInfo
import io.micronaut.configuration.kafka.annotation.KafkaKey
import io.micronaut.configuration.kafka.annotation.KafkaListener
import io.micronaut.configuration.kafka.annotation.Topic
import io.micronaut.context.annotation.Requires
import io.micronaut.serde.annotation.Serdeable

@Requires(property = 'spec.name', value = 'FavoriteEventListenerTest')
@KafkaListener
class FavoriteEventListener {

    // tag::commonSupertype[]
    @Topic('favorites-events')
    void receive(@KafkaKey String customerId, FavoriteEvent event) {
        if (event instanceof FavoriteSaved) {
            // process the save event for this customer
        } else if (event instanceof FavoriteDeleted) {
            // process the delete event for this customer
        }
    }

    // The "type" property of the JSON tells the events apart
    @Serdeable
    @JsonTypeInfo(use = JsonTypeInfo.Id.NAME, property = 'type')
    @JsonSubTypes([
        @JsonSubTypes.Type(value = FavoriteSaved, name = 'saved'),
        @JsonSubTypes.Type(value = FavoriteDeleted, name = 'deleted')
    ])
    static abstract class FavoriteEvent {
        String product
    }

    @Serdeable
    static final class FavoriteSaved extends FavoriteEvent {
    }

    @Serdeable
    static final class FavoriteDeleted extends FavoriteEvent {
    }
    // end::commonSupertype[]
}
