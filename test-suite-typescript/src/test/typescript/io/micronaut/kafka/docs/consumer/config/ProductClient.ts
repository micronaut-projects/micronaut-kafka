import { KafkaClient, KafkaKey, Topic } from "java:io.micronaut.configuration.kafka.annotation";
import { Requires } from "java:io.micronaut.context.annotation";
import { provided } from "micronaut";
import { Product } from "../../Product";

@Requires({ property: "spec.name", value: "ConfigProductListenerTest" })
@KafkaClient("product-client")
export abstract class ProductClient {
    @Topic("awesome-products")
    send(@KafkaKey brand: string, product: Product): Promise<void> { return provided(); }
}
