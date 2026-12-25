package io.micronaut.kafka.docs.consumer.topics;

import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import io.micronaut.configuration.kafka.annotation.KafkaKey;
import io.micronaut.configuration.kafka.annotation.KafkaListener;
import io.micronaut.configuration.kafka.annotation.Topic;
import io.micronaut.context.annotation.Requires;
import io.micronaut.serde.annotation.Serdeable;

@Requires(property = "spec.name", value = "FavoriteEventListenerTest")
@KafkaListener
public class FavoriteEventListener {

    // tag::commonSupertype[]
    @Topic("favorites-events")
    public void receive(@KafkaKey String customerId, FavoriteEvent event) {
        if (event instanceof FavoriteSaved) {
            // process the save event for this customer
        } else if (event instanceof FavoriteDeleted) {
            // process the delete event for this customer
        }
    }

    // The "type" property of the JSON tells the events apart
    @Serdeable
    @JsonTypeInfo(use = JsonTypeInfo.Id.NAME, property = "type")
    @JsonSubTypes({
        @JsonSubTypes.Type(value = FavoriteSaved.class, name = "saved"),
        @JsonSubTypes.Type(value = FavoriteDeleted.class, name = "deleted")
    })
    sealed interface FavoriteEvent permits FavoriteSaved, FavoriteDeleted {
    }

    @Serdeable
    record FavoriteSaved(String product) implements FavoriteEvent {
    }

    @Serdeable
    record FavoriteDeleted(String product) implements FavoriteEvent {
    }
    // end::commonSupertype[]
}
