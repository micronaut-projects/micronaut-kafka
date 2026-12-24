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
@Property({ name: "micronaut.executors.kafka-transactions.type", value: "fixed" })
@Property({ name: "micronaut.executors.kafka-transactions.n-threads", value: "1" })
export class TransactionalProducerTest {
    @Inject private readonly producer!: TransactionalProducer;

    @Inject private readonly listener!: CommittedMessageListener;

    @Test
    async testTransactionsOfOverlappingCallersAreCommitted(): Promise<void> {
        const { producer, listener } = this;
        const messages = Array.from({ length: 20 }, (_, i) => `message-${i}`);
        // every call is made before the first transaction ends
        await Promise.all(messages.map(message => producer.send(message)));

        await eventually(() => listener.messages.length === messages.length);
        Assertions.assertEquals([...messages].sort().join(), [...listener.messages].sort().join());
    }
}
