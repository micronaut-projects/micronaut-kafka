import { DefaultKafkaListenerExceptionHandler, KafkaListenerException, KafkaListenerExceptionHandler } from "java:io.micronaut.configuration.kafka.exceptions";
import { Replaces, Requires } from "java:io.micronaut.context.annotation";
import { OneObject } from "java:io.micronaut.context.typescript";
import { Singleton } from "java:jakarta.inject";

@Requires({ property: "spec.name", value: "ConfigProductListenerTest" })
@Replaces(DefaultKafkaListenerExceptionHandler)
@OneObject
@Singleton
export class ListenerFailures implements KafkaListenerExceptionHandler {
    readonly messages: string[] = [];

    handle(exception: KafkaListenerException): void {
        this.messages.push(`${exception.getMessage()}`);
    }
}
