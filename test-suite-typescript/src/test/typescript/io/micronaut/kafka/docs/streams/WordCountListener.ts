// tag::imports[]
import { KafkaKey, KafkaListener, OffsetReset, Topic } from "java:io.micronaut.configuration.kafka.annotation";
import { OneObject } from "java:io.micronaut.context.typescript";
import type { long } from "micronaut";
// end::imports[]
import { Requires } from "java:io.micronaut.context.annotation";

@Requires({ property: "spec.name", value: "WordCountStreamTest" })
// tag::clazz[]
@OneObject
@KafkaListener({ offsetReset: OffsetReset.EARLIEST, groupId: "WordCountListener" })
export class WordCountListener {

    private readonly wordCounts = new Map<string, long>();

    @Topic("streams-wordcount-output")
    count(@KafkaKey word: string, count: long): void {
        this.wordCounts.set(word, count);
    }

    getCount(word: string): long {
        return this.wordCounts.get(word) ?? 0;
    }

    getWordCounts(): Map<string, long> {
        return new Map(this.wordCounts);
    }
}
// end::clazz[]
