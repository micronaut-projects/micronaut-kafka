import { KafkaClient, Topic } from "java:io.micronaut.configuration.kafka.annotation";
import { Requires } from "java:io.micronaut.context.annotation";
import { provided } from "micronaut";
import { Product } from "../../Product";

@Requires({ property: "spec.name", value: "ConsumerRebalanceListenerTest" })
@KafkaClient
export abstract class ProductClient {
    @Topic("fantastic-products")
    produce(product: Product): Promise<void> { return provided(); }
}
