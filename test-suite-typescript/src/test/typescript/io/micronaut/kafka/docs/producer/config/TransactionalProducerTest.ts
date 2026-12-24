import { KafkaListener, OffsetReset, Topic } from "java:io.micronaut.configuration.kafka.annotation";
import { Property, Requires } from "java:io.micronaut.context.annotation";
import { OneObject } from "java:io.micronaut.context.typescript";
import { MicronautTest } from "java:io.micronaut.test.extensions.junit5.annotation";
import { Inject } from "java:jakarta.inject";
import { IsolationLevel } from "java:org.apache.kafka.common";
import { Assertions, Test } from "java:org.junit.jupiter.api";
import { eventually } from "../../Eventually";
import { TransactionalProducer } from "./TransactionalProducer";

@Requires({ property: "spec.name", value: "TransactionalProducerTest" })
@OneObject
@KafkaListener({ offsetReset: OffsetReset.EARLIEST, isolation: IsolationLevel.READ_COMMITTED })
export class CommittedMessageListener {
    readonly messages: string[] = [];

    @Topic("messages")
    receive(message: string): void {
        this.messages.push(message);
    }
}

@MicronautTest({ environments: ["kafka"] })
@Property({ name: "spec.name", value: "TransactionalProducerTest" })
export class TransactionalProducerTest {
    @Inject private readonly producer!: TransactionalProducer;

    @Inject private readonly listener!: CommittedMessageListener;

    @Test
    async testEachMessageIsCommitted(): Promise<void> {
        const { producer, listener } = this;
        producer.send("one");
        producer.send("two");

        await eventually(() => listener.messages.length === 2);
        Assertions.assertEquals("one,two", listener.messages.join());
    }
}
