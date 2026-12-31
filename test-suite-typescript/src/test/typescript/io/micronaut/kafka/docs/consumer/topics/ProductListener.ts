import { KafkaKey, KafkaListener, Topic } from "java:io.micronaut.configuration.kafka.annotation";
import { Requires } from "java:io.micronaut.context.annotation";

@Requires({ property: "spec.name", value: "TopicsProductListenerTest" })
@KafkaListener
export class ProductListener {

    // tag::multiTopics[]
    @Topic(["fun-products", "awesome-products"])
    receiveMultiTopics(@KafkaKey brand: string, name: string): void {
        console.info(`Got Product - ${name} by ${brand}`);
    }
    // end::multiTopics[]

    // tag::patternTopics[]
    @Topic({ patterns: "products-\\w+" })
    receivePatternTopics(@KafkaKey brand: string, name: string): void {
        console.info(`Got Product - ${name} by ${brand}`);
    }
    // end::patternTopics[]
}
