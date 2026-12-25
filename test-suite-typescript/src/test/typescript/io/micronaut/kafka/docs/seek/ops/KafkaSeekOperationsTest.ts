import { Property } from "java:io.micronaut.context.annotation";
import { MicronautTest } from "java:io.micronaut.test.extensions.junit5.annotation";
import { Inject } from "java:jakarta.inject";
import { Assertions, Test } from "java:org.junit.jupiter.api";
import { eventually } from "../../Eventually";
import { Product } from "../../Product";
import { ProductClient } from "./ProductClient";
import { ProductListener } from "./ProductListener";

@MicronautTest({ environments: ["kafka"] })
@Property({ name: "spec.name", value: "KafkaSeekOperationsTest" })
export class KafkaSeekOperationsTest {
    @Inject private readonly consumer!: ProductListener;

    @Inject private readonly client!: ProductClient;

    @Test
    async testProductListener(): Promise<void> {
        const { consumer, client } = this;
        await eventually(() => consumer.processed.length > 0);

        // the listener moves to the end of the partition: it never gets the second product, but a later one
        for (let i = 0; i < 40 && consumer.processed.length === 1; i++) {
            await client.produce(new Product("Cherry", i));
            await new Promise<void>(resolve => setTimeout(resolve, 500));
        }
        Assertions.assertEquals("Apple,Cherry", consumer.processed.slice(0, 2).map(product => product.name).join());
    }
}
