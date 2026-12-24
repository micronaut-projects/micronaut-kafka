import { Property } from "java:io.micronaut.context.annotation";
import { TaskExecutors } from "java:io.micronaut.scheduling";
import { ExecuteOn } from "java:io.micronaut.scheduling.annotation";
import { MicronautTest } from "java:io.micronaut.test.extensions.junit5.annotation";
import { Inject } from "java:jakarta.inject";
import { AdminClient } from "java:org.apache.kafka.clients.admin";
import { TopicPartition } from "java:org.apache.kafka.common";
import { Assertions, Test } from "java:org.junit.jupiter.api";
import { eventually } from "../../Eventually";
import { Product } from "../../Product";
import { ListenerFailures } from "./ListenerFailures";
import { ProductClient } from "./ProductClient";

@MicronautTest({ environments: ["kafka"] })
@Property({ name: "spec.name", value: "ConfigProductListenerTest" })
@Property({ name: "kafka.consumers.default.auto.offset.reset", value: "earliest" })
@Property({ name: "kafka.consumers.default.auto.commit.interval.ms", value: "500" })
export class ConfigProductListenerTest {
    @Inject private readonly client!: ProductClient;

    @Inject private readonly admin!: AdminClient;

    @Inject private readonly failures!: ListenerFailures;

    @Test
    @ExecuteOn(TaskExecutors.BLOCKING)
    async testSendProduct(): Promise<void> {
        const { client, admin, failures } = this;
        await client.send("Nike", new Product("Blue Trainers", 5));

        // the consumer group of the listener has handled the product
        const partition = new TopicPartition("awesome-products", 0);
        await eventually(() =>
            admin.listConsumerGroupOffsets("products").partitionsToOffsetAndMetadata().get().get(partition)?.offset() === 1);
        Assertions.assertEquals("", failures.messages.join());
    }
}
