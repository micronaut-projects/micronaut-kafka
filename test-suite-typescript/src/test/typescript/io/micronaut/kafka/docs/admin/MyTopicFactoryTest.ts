import { KafkaNewTopics } from "java:io.micronaut.configuration.kafka.admin";
import { Property } from "java:io.micronaut.context.annotation";
import { MicronautTest } from "java:io.micronaut.test.extensions.junit5.annotation";
import { Inject } from "java:jakarta.inject";
import { Assertions, Test } from "java:org.junit.jupiter.api";
import { eventually } from "../Eventually";

@MicronautTest({ environments: ["kafka"] })
@Property({ name: "spec.name", value: "MyTopicFactoryTest" })
export class MyTopicFactoryTest {
    @Inject private readonly newTopics!: KafkaNewTopics;

    @Test
    async testNewTopics(): Promise<void> {
        const { newTopics } = this;
        await eventually(() => this.areNewTopicsDone(newTopics));
        Assertions.assertEquals(1, newTopics.getResult().numPartitions("my-new-topic-1").get());
        Assertions.assertEquals(2, newTopics.getResult().numPartitions("my-new-topic-2").get());
    }

    // tag::result[]
    areNewTopicsDone(newTopics: KafkaNewTopics): boolean {
        return newTopics.getResult().all().isDone();
    }
    // end::result[]
}
