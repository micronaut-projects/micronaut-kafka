import { ApplicationContext } from "java:io.micronaut.context";
import { Property } from "java:io.micronaut.context.annotation";
import { MicronautTest } from "java:io.micronaut.test.extensions.junit5.annotation";
import { Inject } from "java:jakarta.inject";
import { Assertions, Test } from "java:org.junit.jupiter.api";
import { KafkaStreams } from "java:org.apache.kafka.streams";
import { eventually } from "../Eventually";
import { InteractiveQueryServiceExample } from "./InteractiveQueryServiceExample";
import { WordCountClient } from "./WordCountClient";
import { WordCountListener } from "./WordCountListener";

@MicronautTest({ environments: ["kafka"] })
@Property({ name: "spec.name", value: "WordCountStreamTest" })
@Property({ name: "micronaut.application.name", value: "test-suite-typescript-word-count-stream" })
@Property({ name: "kafka.streams.default.application.id", value: "test-suite-typescript-word-count-stream-${random.uuid}" })
@Property({ name: "kafka.streams.my-stream.application.id", value: "test-suite-typescript-my-stream-${random.uuid}" })
@Property({ name: "kafka.streams.my-stream.start-kafka-streams", value: "false" })
@Property({ name: "kafka.streams.my-other-stream.application.id", value: "test-suite-typescript-my-other-stream-${random.uuid}" })
@Property({ name: "kafka.streams.my-other-stream.start-kafka-streams", value: "false" })
export class WordCountStreamTest {
    @Inject private readonly ctx!: ApplicationContext;

    @Inject private readonly client!: WordCountClient;

    @Inject private readonly listener!: WordCountListener;

    @Inject private readonly queries!: InteractiveQueryServiceExample;

    @Test
    async testWordCounter(): Promise<void> {
        const { ctx, client, listener, queries } = this;
        await eventually(() => {
            const states = [...ctx.getBeansOfType(KafkaStreams)].map(streams => streams.state());
            return states.length === 3
                && states.filter(state => state.isRunningOrRebalancing()).length === 1
                && states.filter(state => state === KafkaStreams.State.CREATED).length === 2;
        }, 30);

        await client.publishSentence("test to test for words");

        await eventually(() => listener.getWordCounts().size === 4 && listener.getCount("test") === 2, 30);
        Assertions.assertEquals(1, listener.getCount("to"));
        Assertions.assertEquals(1, listener.getCount("for"));
        Assertions.assertEquals(1, listener.getCount("words"));
        Assertions.assertEquals(2, queries.getWordCount("word-count-store-typescript", "test"));
    }
}
