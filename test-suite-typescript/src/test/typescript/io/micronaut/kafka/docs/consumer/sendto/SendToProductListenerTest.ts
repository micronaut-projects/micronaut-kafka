import { Property } from "java:io.micronaut.context.annotation";
import { MicronautTest } from "java:io.micronaut.test.extensions.junit5.annotation";
import { Inject } from "java:jakarta.inject";
import { Assertions, Test } from "java:org.junit.jupiter.api";
import { eventually } from "../../Eventually";
import { Product } from "../../Product";
import { ProductClient } from "./ProductClient";
import { QuantityListener } from "./QuantityListener";

@MicronautTest({ environments: ["kafka"] })
@Property({ name: "spec.name", value: "SendToProductListenerTest" })
export class SendToProductListenerTest {
    @Inject private readonly client!: ProductClient;

    @Inject private readonly listener!: QuantityListener;

    @Test
    async testSendProduct(): Promise<void> {
        const { client, listener } = this;
        await client.send("Nike", new Product("Blue Trainers", 5));

        // the methods of the listener share a consumer group: one of them receives the product and sends its quantity
        await eventually(() => listener.quantities.length > 0);
        Assertions.assertEquals("Nike|5", listener.quantities.join());
    }
}
