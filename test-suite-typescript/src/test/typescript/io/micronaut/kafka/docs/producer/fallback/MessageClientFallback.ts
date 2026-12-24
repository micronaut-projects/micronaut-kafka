// tag::imports[]
import { Replaces, Requires } from "java:io.micronaut.context.annotation";
import { StringUtils } from "java:io.micronaut.core.util";
import { Singleton } from "java:jakarta.inject";
import { MessageClient } from "./MessageClient";
// end::imports[]

@Requires({ property: "spec.name", value: "MessageClientFallbackTest" })
// tag::clazz[]
@Requires({ property: "kafka.enabled", notEquals: StringUtils.TRUE, defaultValue: StringUtils.TRUE }) // <1>
@Replaces(MessageClient) // <2>
@Singleton
export class MessageClientFallback extends MessageClient { // <3>

    async send(message: string): Promise<void> {
        throw new Error("Kafka is not available"); // <4>
    }
}
// end::clazz[]
