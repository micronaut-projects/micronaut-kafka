import { ApplicationContext } from "java:io.micronaut.context";
import { Property } from "java:io.micronaut.context.annotation";
import { MicronautTest } from "java:io.micronaut.test.extensions.junit5.annotation";
import { Inject } from "java:jakarta.inject";
import { Assertions, Test } from "java:org.junit.jupiter.api";
import { MessageClient } from "./MessageClient";
import { MessageClientFallback } from "./MessageClientFallback";

@MicronautTest
@Property({ name: "spec.name", value: "MessageClientFallbackTest" })
@Property({ name: "kafka.enabled", value: "false" })
export class MessageClientFallbackTest {
    @Inject private readonly context!: ApplicationContext;

    @Test
    async contextContainsFallbackBean(): Promise<void> {
        const bean = this.context.getBean(MessageClient);
        Assertions.assertTrue(this.context.containsBean(MessageClientFallback));
        let error: unknown = null;
        try {
            await bean.send("message");
        } catch (e) {
            error = e;
        }
        Assertions.assertTrue(`${error}`.includes("Kafka is not available"), `${error}`);
    }
}
