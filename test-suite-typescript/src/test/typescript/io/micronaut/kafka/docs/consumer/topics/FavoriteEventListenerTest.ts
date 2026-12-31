import { KafkaClient, KafkaKey, Topic } from "java:io.micronaut.configuration.kafka.annotation";
import { Property, Requires } from "java:io.micronaut.context.annotation";
import { MicronautTest } from "java:io.micronaut.test.extensions.junit5.annotation";
import { Inject } from "java:jakarta.inject";
import { Assertions, Test } from "java:org.junit.jupiter.api";
import { provided } from "micronaut";
import { eventually } from "../../Eventually";
import { FavoriteDeleted, FavoriteEvent, FavoriteEventListener, FavoriteSaved } from "./FavoriteEventListener";

@Requires({ property: "spec.name", value: "FavoriteEventListenerTest" })
@KafkaClient
export abstract class FavoriteEventClient {
    @Topic("favorites-events")
    send(@KafkaKey customerId: string, event: FavoriteEvent): Promise<void> { return provided(); }
}

@MicronautTest({ environments: ["kafka"] })
@Property({ name: "spec.name", value: "FavoriteEventListenerTest" })
export class FavoriteEventListenerTest {
    @Inject private readonly client!: FavoriteEventClient;

    @Inject private readonly listener!: FavoriteEventListener;

    @Test
    async testEachEventReachesItsBranch(): Promise<void> {
        const { client, listener } = this;
        await client.send("customer-1", new FavoriteSaved());
        await client.send("customer-1", new FavoriteDeleted());

        await eventually(() => listener.processed.length === 2);
        Assertions.assertEquals("saved customer-1,deleted customer-1", listener.processed.join());
    }
}
