import { KafkaKey, KafkaListener, Topic } from "java:io.micronaut.configuration.kafka.annotation";
import { Requires } from "java:io.micronaut.context.annotation";
import { Blocking } from "java:io.micronaut.core.annotation";
import { Product } from "../../Product";

@Requires({ property: "spec.name", value: "ReactiveProductListenerTest" })
@KafkaListener
export class ProductListener {

    // tag::method[]
    @Topic("reactive-products")
    async *receive(@KafkaKey brand: string, // <1>
                   products: AsyncIterable<Product>): AsyncIterable<Product> { // <2>
        for await (const product of products) {
            console.info(`Got Product - ${product.name} by ${brand}`); // <3>
            yield product;
        }
    }
    // end::method[]

    // tag::blocking[]
    @Blocking
    @Topic("reactive-products")
    async *receiveBlocking(@KafkaKey brand: string, products: AsyncIterable<Product>): AsyncIterable<Product> {
        for await (const product of products) {
            console.info(`Got Product - ${product.name} by ${brand}`);
            yield product;
        }
    }
    // end::blocking[]
}
