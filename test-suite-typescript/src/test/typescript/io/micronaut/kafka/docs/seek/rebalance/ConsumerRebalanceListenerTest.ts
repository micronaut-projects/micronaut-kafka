import { Property } from "java:io.micronaut.context.annotation";
import { MicronautTest } from "java:io.micronaut.test.extensions.junit5.annotation";
import { Inject } from "java:jakarta.inject";
import { Assertions, Test } from "java:org.junit.jupiter.api";
import { eventually } from "../../Eventually";
import { ProcessedProducts } from "../ProcessedProducts";

@MicronautTest({ environments: ["kafka"] })
@Property({ name: "spec.name", value: "ConsumerRebalanceListenerTest" })
export class ConsumerRebalanceListenerTest {
    @Inject private readonly processed!: ProcessedProducts;

    @Test
    async testProductListener(): Promise<void> {
        const { processed } = this;
        await eventually(() => processed.names().length > 0);
        Assertions.assertEquals("Banana", processed.names().join());
    }
}
