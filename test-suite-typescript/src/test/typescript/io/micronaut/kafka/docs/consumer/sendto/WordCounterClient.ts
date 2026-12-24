import { KafkaClient, Topic } from "java:io.micronaut.configuration.kafka.annotation";
import { Requires } from "java:io.micronaut.context.annotation";
import { provided } from "micronaut";

@Requires({ property: "spec.name", value: "WordCounterTest" })
@KafkaClient("word-counter-producer")
export abstract class WordCounterClient {
    @Topic("tx-incoming-strings")
    send(words: string): Promise<void> { return provided(); }
}
