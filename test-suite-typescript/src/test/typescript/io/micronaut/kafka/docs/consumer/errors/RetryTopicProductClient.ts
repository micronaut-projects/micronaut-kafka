import { KafkaClient, Topic } from "java:io.micronaut.configuration.kafka.annotation";
import { Requires } from "java:io.micronaut.context.annotation";
import { provided } from "micronaut";

@Requires({ property: "spec.name", value: "RetryTopicProductListenerTest" })
// tag::client[]
@KafkaClient("product-client")
export abstract class RetryTopicProductClient {

    @Topic("products")
    sendProduct(product: string): Promise<void> { return provided(); }
}
// end::client[]
