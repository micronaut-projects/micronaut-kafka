import { ErrorStrategy, ErrorStrategyValue, KafkaListener, Topic } from "java:io.micronaut.configuration.kafka.annotation";
import { Requires } from "java:io.micronaut.context.annotation";
import { MessageHeaders } from "java:io.micronaut.messaging";
import { String } from "java:java.lang";

@Requires({ property: "spec.name", value: "RetryTopicProductListenerTest" })
// tag::listener[]
@KafkaListener({
    value: "product-retry-group",
    errorStrategy: ErrorStrategy({
        value: ErrorStrategyValue.RETRY_TOPIC_ON_ERROR,
        retryTopicSuffixes: ["-retry-5s", "-retry-30s"],
        retryTopicDelays: ["5s", "30s"],
        dlq: "products-dlt"
    })
})
export class RetryTopicProductListener {

    @Topic("products")
    receive(product: string, headers: MessageHeaders): void {
        const retryAttempt = headers.get("micronaut-kafka-retry-attempt", String).orElse("initial");
        const sourceTopic = headers.get("micronaut-kafka-original-topic", String).orElse("products");
        console.log(`Processing ${product} from ${sourceTopic} (attempt=${retryAttempt})`);
    }
}
// end::listener[]
