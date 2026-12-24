// tag::imports[]
import { BeforeKafkaStreamStart } from "java:io.micronaut.configuration.kafka.streams.event";
import { ApplicationEventListener } from "java:io.micronaut.context.event";
import { OneObject } from "java:io.micronaut.context.typescript";
import { Singleton } from "java:jakarta.inject";
import { Throwable } from "java:java.lang";
import { StreamsUncaughtExceptionHandler } from "java:org.apache.kafka.streams.errors";
// end::imports[]
import { Requires } from "java:io.micronaut.context.annotation";

@Requires({ property: "spec.name", value: "MyStreamsUncaughtExceptionHandlerTest" })
// tag::clazz[]
@OneObject
@Singleton
export class MyStreamsUncaughtExceptionHandler
    implements ApplicationEventListener.Required<BeforeKafkaStreamStart>, StreamsUncaughtExceptionHandler {

    dangerAvoided = false;

    onApplicationEvent(event: BeforeKafkaStreamStart): void {
        event.getKafkaStreams().setUncaughtExceptionHandler(this);
    }

    handle(exception: Throwable): StreamsUncaughtExceptionHandler.StreamThreadExceptionResponse {
        if (exception.getCause() instanceof MyError) {
            this.dangerAvoided = true;
            return StreamsUncaughtExceptionHandler.StreamThreadExceptionResponse.REPLACE_THREAD;
        }
        return StreamsUncaughtExceptionHandler.StreamThreadExceptionResponse.SHUTDOWN_APPLICATION;
    }
}
// end::clazz[]

export class MyError extends Error {
}
