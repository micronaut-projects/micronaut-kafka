import { KafkaMessage } from "java:io.micronaut.configuration.kafka";
import { KafkaListener, OffsetReset, OffsetStrategy, Topic } from "java:io.micronaut.configuration.kafka.annotation";
import { Requires } from "java:io.micronaut.context.annotation";
import { SendTo } from "java:io.micronaut.messaging.annotation";
import { IsolationLevel } from "java:org.apache.kafka.common";
import type { bytes, int } from "micronaut";

@Requires({ property: "spec.name", value: "WordCounterTest" })
// tag::transactional[]
@KafkaListener({
    offsetReset: OffsetReset.EARLIEST,
    producerClientId: "word-counter-producer", // <1>
    producerTransactionalId: "tx-word-counter-id", // <2>
    offsetStrategy: OffsetStrategy.SEND_TO_TRANSACTION, // <3>
    isolation: IsolationLevel.READ_COMMITTED // <4>
})
export class WordCounter {

    @Topic("tx-incoming-strings")
    @SendTo("my-words-count")
    wordsCounter(text: string): KafkaMessage<bytes, int>[] {
        const counts = new Map<string, int>();
        for (const word of text.split(/\s+/)) {
            counts.set(word, (counts.get(word) ?? 0) + 1);
        }
        const encoder = new TextEncoder();
        return [...counts].map(([word, count]) =>
            KafkaMessage.Builder.withBody<bytes, int>(count).key(encoder.encode(word)).build());
    }
}
// end::transactional[]
