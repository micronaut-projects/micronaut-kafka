import { KafkaKey, KafkaListener, Topic } from "java:io.micronaut.configuration.kafka.annotation";
import { Requires } from "java:io.micronaut.context.annotation";
import { Serdeable } from "java:io.micronaut.serde.annotation";

@Serdeable
export abstract class FavoriteEvent {
}

@Serdeable
export class FavoriteSaved extends FavoriteEvent {
}

@Serdeable
export class FavoriteDeleted extends FavoriteEvent {
}

@Requires({ property: "spec.name", value: "FavoriteEventListenerTest" })
@KafkaListener
export class FavoriteEventListener {

    // tag::commonSupertype[]
    @Topic("favorites-events")
    receive(@KafkaKey customerId: string, event: FavoriteEvent): void {
        if (event instanceof FavoriteSaved) {
            // process the save event for this customer
        } else if (event instanceof FavoriteDeleted) {
            // process the delete event for this customer
        }
    }
    // end::commonSupertype[]
}
