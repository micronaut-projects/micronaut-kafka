// tag::imports[]
import { KafkaKey, KafkaListener, OffsetReset, Topic } from "java:io.micronaut.configuration.kafka.annotation";
import { SendTo } from "java:io.micronaut.messaging.annotation";
import type { int } from "micronaut";
import { Product } from "../../Product";
// end::imports[]
import { Requires } from "java:io.micronaut.context.annotation";

@Requires({ property: "spec.name", value: "SendToProductListenerTest" })
// a consumer group for each method: both receive every product
@KafkaListener({ offsetReset: OffsetReset.EARLIEST, uniqueGroupId: true, uniqueGroupIdDeleteOnShutdown: true })
export class ProductListener {

    // tag::method[]
    @Topic("sendto-products") // <1>
    @SendTo("product-quantities") // <2>
    receive(@KafkaKey brand: string, product: Product): int {
        console.info(`Got Product - ${product.name} by ${brand}`);

        return product.quantity; // <3>
    }
    // end::method[]

    // tag::reactive[]
    @Topic("sendto-products") // <1>
    @SendTo("product-quantities") // <2>
    async *receiveProduct(@KafkaKey brand: string, products: AsyncIterable<Product>): AsyncIterable<int> {
        for await (const product of products) {
            console.info(`Got Product - ${product.name} by ${brand}`);

            yield product.quantity; // <3>
        }
    }
    // end::reactive[]
}
