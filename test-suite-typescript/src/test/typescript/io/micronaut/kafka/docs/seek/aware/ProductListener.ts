import { ConsumerSeekAware } from "java:io.micronaut.configuration.kafka";
import { KafkaListener, Topic } from "java:io.micronaut.configuration.kafka.annotation";
import { KafkaSeeker, KafkaSeekOperation } from "java:io.micronaut.configuration.kafka.seek";
import { Requires } from "java:io.micronaut.context.annotation";
import { TaskExecutors } from "java:io.micronaut.scheduling";
import { ExecuteOn } from "java:io.micronaut.scheduling.annotation";
import { TopicPartition } from "java:org.apache.kafka.common";
import type { JavaCollection } from "micronaut";
import { Product } from "../../Product";
import { ProcessedProducts } from "../ProcessedProducts";
import { ProductListenerConfiguration } from "./ProductListenerConfiguration";

@KafkaListener
@Requires({ property: "spec.name", value: "ConsumerSeekAwareTest" })
export class ProductListener implements ConsumerSeekAware.Required { // <1>

    constructor(private readonly processed: ProcessedProducts, config: ProductListenerConfiguration) {
        // ...
    }

    @Topic("wonderful-products")
    receive(product: Product): void {
        this.processed.add(product);
    }

    @ExecuteOn(TaskExecutors.MESSAGE_CONSUMER)
    onPartitionsRevoked(partitions: JavaCollection<TopicPartition>): void { // <2>
        // save offsets here
    }

    @ExecuteOn(TaskExecutors.MESSAGE_CONSUMER)
    onPartitionsAssigned(partitions: JavaCollection<TopicPartition>, seeker: KafkaSeeker): void { // <3>
        // seek to offset here
        for (const partition of partitions) {
            seeker.perform(KafkaSeekOperation.seek(partition, 1));
        }
    }
}
