import { ErrorStrategy, ErrorStrategyValue, KafkaListener } from "java:io.micronaut.configuration.kafka.annotation";
import { Requires } from "java:io.micronaut.context.annotation";

export class MyError extends Error {
}

export class MySecondError extends Error {
}

@Requires({ property: "spec.name", value: "ExceptionProductListenerTest" })
// tag::annotation[]
@KafkaListener({
    value: "myGroup",
    errorStrategy: ErrorStrategy({
        value: ErrorStrategyValue.RETRY_ON_ERROR,
        retryDelay: "50ms",
        retryCount: 3,
        exceptionTypes: [MyError, MySecondError]
    })
})
// end::annotation[]
export class ExceptionProductListener {
}

