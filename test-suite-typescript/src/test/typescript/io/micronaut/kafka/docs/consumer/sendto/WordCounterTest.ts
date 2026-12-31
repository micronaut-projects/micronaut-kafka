import { Property } from "java:io.micronaut.context.annotation";
import { MicronautTest } from "java:io.micronaut.test.extensions.junit5.annotation";
import { Inject } from "java:jakarta.inject";
import { Assertions, Test } from "java:org.junit.jupiter.api";
import { eventually } from "../../Eventually";
import { WordCounterClient } from "./WordCounterClient";
import { WordCountListener } from "./WordCountListener";

@MicronautTest({ environments: ["kafka"] })
@Property({ name: "spec.name", value: "WordCounterTest" })
@Property({ name: "kafka.streams.enabled", value: "false" })
export class WordCounterTest {
    @Inject private readonly client!: WordCounterClient;

    @Inject private readonly listener!: WordCountListener;

    @Test
    async testWordCounter(): Promise<void> {
        const { client, listener } = this;
        await client.send("test to test for words");

        await eventually(() => listener.wordCount.length === 4);
        Assertions.assertEquals("for=1,test=2,to=1,words=1", [...listener.wordCount].sort().join());
    }
}
