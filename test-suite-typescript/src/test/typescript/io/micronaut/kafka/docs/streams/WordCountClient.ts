// tag::imports[]
import { KafkaClient, Topic } from "java:io.micronaut.configuration.kafka.annotation";
import { provided } from "micronaut";
// end::imports[]
import { Requires } from "java:io.micronaut.context.annotation";

@Requires({ property: "spec.name", value: "WordCountStreamTest" })
// tag::clazz[]
@KafkaClient
export abstract class WordCountClient {

    @Topic("streams-plaintext-input")
    publishSentence(sentence: string): Promise<void> { return provided(); }
}
// end::clazz[]
