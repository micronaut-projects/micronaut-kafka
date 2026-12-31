import { ErrorStrategy, ErrorStrategyValue, KafkaListener } from "java:io.micronaut.configuration.kafka.annotation";
import { KafkaListenerException } from "java:io.micronaut.configuration.kafka.exceptions";
import { ConditionalRetryBehaviourHandler } from "java:io.micronaut.configuration.kafka.retry";
import { Requires } from "java:io.micronaut.context.annotation";

@Requires({ property: "spec.name", value: "RetryProductListenerTest" })
// tag::annotation[]
@KafkaListener({
    value: "myGroup",
    errorStrategy: ErrorStrategy({
        value: ErrorStrategyValue.RETRY_CONDITIONALLY_ON_ERROR
    })
})
export class ConditionalRetryListener implements ConditionalRetryBehaviourHandler {

    conditionalRetryBehaviour(exception: KafkaListenerException): ConditionalRetryBehaviourHandler.ConditionalRetryBehaviour {
        return shouldRetry(exception)
            ? ConditionalRetryBehaviourHandler.ConditionalRetryBehaviour.RETRY
            : ConditionalRetryBehaviourHandler.ConditionalRetryBehaviour.SKIP;
    }

    // ...
}
// end::annotation[]

function shouldRetry(exception: KafkaListenerException): boolean {
    return true;
}
