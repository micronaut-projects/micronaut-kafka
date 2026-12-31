import { ConsumerAware } from "java:io.micronaut.configuration.kafka";
import { KafkaListener, OffsetReset, Topic } from "java:io.micronaut.configuration.kafka.annotation";
import { Requires } from "java:io.micronaut.context.annotation";
import { OneObject } from "java:io.micronaut.context.typescript";
import { TaskExecutors } from "java:io.micronaut.scheduling";
import { ExecuteOn } from "java:io.micronaut.scheduling.annotation";
import { Singleton } from "java:jakarta.inject";
import { Consumer, ConsumerRebalanceListener } from "java:org.apache.kafka.clients.consumer";
import { TopicPartition } from "java:org.apache.kafka.common";
import type { JavaCollection } from "micronaut";
import { Product } from "../../Product";
import { ProcessedProducts } from "../ProcessedProducts";
import { ProductListenerConfiguration } from "./ProductListenerConfiguration";

@OneObject
@Singleton
export class ProductConsumer {
    private consumer!: Consumer<any, any>;

    get(): Consumer<any, any> {
        return this.consumer;
    }

    set(consumer: Consumer<any, any>): void {
        this.consumer = consumer;
    }
}

@KafkaListener({ offsetReset: OffsetReset.EARLIEST })
@Requires({ property: "spec.name", value: "ConsumerRebalanceListenerTest" })
export class ProductListener implements ConsumerRebalanceListener.Required, ConsumerAware {

    constructor(private readonly consumer: ProductConsumer,
                private readonly processed: ProcessedProducts,
                config: ProductListenerConfiguration) {
        // ...
    }

    setKafkaConsumer(consumer: Consumer<any, any>): void { // <1>
        this.consumer.set(consumer);
    }

    @Topic("fantastic-products")
    receive(product: Product): void {
        this.processed.add(product);
    }

    @ExecuteOn(TaskExecutors.MESSAGE_CONSUMER)
    onPartitionsRevoked(partitions: JavaCollection<TopicPartition>): void { // <2>
        // save offsets here
    }

    @ExecuteOn(TaskExecutors.MESSAGE_CONSUMER)
    onPartitionsAssigned(partitions: JavaCollection<TopicPartition>): void { // <3>
        // seek to offset here
        const consumer = this.consumer.get();
        for (const partition of partitions) {
            consumer.seek(partition, 1);
        }
    }
}
