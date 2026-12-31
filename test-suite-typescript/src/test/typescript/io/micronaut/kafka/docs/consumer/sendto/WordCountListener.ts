import { KafkaKey, KafkaListener, OffsetReset, Topic } from "java:io.micronaut.configuration.kafka.annotation";
import { Requires } from "java:io.micronaut.context.annotation";
import { OneObject } from "java:io.micronaut.context.typescript";
import { IsolationLevel } from "java:org.apache.kafka.common";
import type { bytes } from "micronaut";

@Requires({ property: "spec.name", value: "WordCounterTest" })
@OneObject
@KafkaListener({ offsetReset: OffsetReset.EARLIEST, isolation: IsolationLevel.READ_COMMITTED })
export class WordCountListener {
    readonly wordCount: string[] = [];

    @Topic("my-words-count")
    receive(@KafkaKey key: bytes, count: unknown): void {
        this.wordCount.push(`${new TextDecoder().decode(new Uint8Array(key))}=${count}`);
    }
}
