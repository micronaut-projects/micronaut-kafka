import { KafkaListener, OffsetReset, Topic } from "java:io.micronaut.configuration.kafka.annotation";
import { KafkaSeekOperation, KafkaSeekOperations } from "java:io.micronaut.configuration.kafka.seek";
import { Property, Requires } from "java:io.micronaut.context.annotation";
import { OneObject } from "java:io.micronaut.context.typescript";
import { TopicPartition } from "java:org.apache.kafka.common";
import { Product } from "../../Product";
import { ProductListenerConfiguration } from "./ProductListenerConfiguration";

@OneObject
@KafkaListener({ offsetReset: OffsetReset.EARLIEST, properties: Property({ name: "max.poll.records", value: "1" }) })
@Requires({ property: "spec.name", value: "KafkaSeekOperationsTest" })
export class ProductListener {
    readonly processed: Product[] = [];

    constructor(config: ProductListenerConfiguration) {
        // ...
    }

    @Topic("amazing-products")
    receive(product: Product, ops: KafkaSeekOperations): void { // <1>
        this.processed.push(product);
        ops.defer(KafkaSeekOperation.seekToEnd(new TopicPartition("amazing-products", 0))); // <2>
    }
}
