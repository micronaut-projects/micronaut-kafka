import { ErrorStrategy, ErrorStrategyValue, KafkaListener } from "java:io.micronaut.configuration.kafka.annotation";
import { Requires } from "java:io.micronaut.context.annotation";

@Requires({ property: "spec.name", value: "StrategyProductListenerTest" })
// tag::annotation[]
@KafkaListener({
    value: "myGroup",
    errorStrategy: ErrorStrategy({
        value: ErrorStrategyValue.RETRY_ON_ERROR,
        retryDelay: "50ms",
        retryCount: 3
    })
})
// end::annotation[]
export class StrategyProductListener {
}

