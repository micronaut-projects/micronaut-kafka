// tag::imports[]
import { KafkaKey, KafkaListener, Topic } from "java:io.micronaut.configuration.kafka.annotation";
import { Property } from "java:io.micronaut.context.annotation";
import { ConsumerConfig, ConsumerRecord } from "java:org.apache.kafka.clients.consumer";
import type { int, long } from "micronaut";
import { Product } from "../../Product";
// end::imports[]
import { Requires } from "java:io.micronaut.context.annotation";

@Requires({ property: "spec.name", value: "ConfigProductListenerTest" })
// tag::clazz[]
@KafkaListener({
    groupId: "products",
    pollTimeout: "500ms",
    properties: Property({ name: ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, value: "10000" })
})
export class ProductListener {
// end::clazz[]

    // tag::method[]
    @Topic("awesome-products")
    receive(@KafkaKey brand: string, // <1>
            product: Product, // <2>
            offset: long, // <3>
            partition: int, // <4>
            topic: string, // <5>
            timestamp: long): void { // <6>
        console.info(`Got Product - ${product.name} by ${brand}`);
    }
    // end::method[]

    // tag::consumeRecord[]
    @Topic("awesome-products")
    receiveRecord(record: ConsumerRecord<string, Product>): void { // <1>
        const product = record.value(); // <2>
        const brand = record.key(); // <3>
        console.info(`Got Product - ${product.name} by ${brand}`);
    }
    // end::consumeRecord[]
}
