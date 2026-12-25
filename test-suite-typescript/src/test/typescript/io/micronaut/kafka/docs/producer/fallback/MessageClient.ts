import { KafkaClient, Topic } from "java:io.micronaut.configuration.kafka.annotation";
import { Requires } from "java:io.micronaut.context.annotation";
import { provided } from "micronaut";

@Requires({ property: "spec.name", value: "MessageClientFallbackTest" })
@KafkaClient
export abstract class MessageClient {
    @Topic("messages")
    send(message: string): Promise<void> { return provided(); }
}
