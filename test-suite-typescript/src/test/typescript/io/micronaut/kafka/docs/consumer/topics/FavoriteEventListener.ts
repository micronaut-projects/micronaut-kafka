import { JsonTypeInfo, JsonTypeName } from "java:com.fasterxml.jackson.annotation";
import { KafkaKey, KafkaListener, OffsetReset, Topic } from "java:io.micronaut.configuration.kafka.annotation";
import { Requires } from "java:io.micronaut.context.annotation";
import { OneObject } from "java:io.micronaut.context.typescript";
import { Serdeable } from "java:io.micronaut.serde.annotation";

// the type is a property of the JSON, so that the listener gets the right class
@Serdeable
@JsonTypeInfo({ use: JsonTypeInfo.Id.NAME, property: "type" })
export abstract class FavoriteEvent {
}

@Serdeable
@JsonTypeName("saved")
export class FavoriteSaved extends FavoriteEvent {
}

@Serdeable
@JsonTypeName("deleted")
export class FavoriteDeleted extends FavoriteEvent {
}

@Requires({ property: "spec.name", value: "FavoriteEventListenerTest" })
@OneObject
@KafkaListener({ offsetReset: OffsetReset.EARLIEST })
export class FavoriteEventListener {
    readonly processed: string[] = [];

    // tag::commonSupertype[]
    @Topic("favorites-events")
    receive(@KafkaKey customerId: string, event: FavoriteEvent): void {
        if (event instanceof FavoriteSaved) {
            // process the save event for this customer
            // end::commonSupertype[]
            this.processed.push(`saved ${customerId}`);
            // tag::commonSupertype[]
        } else if (event instanceof FavoriteDeleted) {
            // process the delete event for this customer
            // end::commonSupertype[]
            this.processed.push(`deleted ${customerId}`);
            // tag::commonSupertype[]
        }
    }
    // end::commonSupertype[]
}
