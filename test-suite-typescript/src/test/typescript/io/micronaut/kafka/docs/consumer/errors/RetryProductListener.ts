import { ErrorStrategy, ErrorStrategyValue, KafkaListener } from "java:io.micronaut.configuration.kafka.annotation";
import { Requires } from "java:io.micronaut.context.annotation";

@Requires({ property: "spec.name", value: "RetryProductListenerTest" })
// tag::annotation[]
@KafkaListener({
    value: "myGroup",
    errorStrategy: ErrorStrategy({
        value: ErrorStrategyValue.RETRY_ON_ERROR,
        retryCountValue: "${my.retry.count}"
    })
})
// end::annotation[]
export class RetryProductListener {
}

