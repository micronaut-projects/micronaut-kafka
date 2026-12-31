// tag::imports[]
import { KafkaListener, OffsetReset, OffsetStrategy, Topic } from "java:io.micronaut.configuration.kafka.annotation";
import { TaskExecutors } from "java:io.micronaut.scheduling";
import { ExecuteOn } from "java:io.micronaut.scheduling.annotation";
import { Consumer, OffsetAndMetadata } from "java:org.apache.kafka.clients.consumer";
import { TopicPartition } from "java:org.apache.kafka.common";
import type { int, long } from "micronaut";
import { Product } from "../../../Product";
// end::imports[]
import { Requires } from "java:io.micronaut.context.annotation";

@Requires({ property: "spec.name", value: "ManualProductListenerTest" })
// tag::clazz[]
@KafkaListener({ offsetReset: OffsetReset.EARLIEST, offsetStrategy: OffsetStrategy.DISABLED }) // <1>
export class ProductListener {

    @Topic("awesome-products")
    @ExecuteOn(TaskExecutors.MESSAGE_CONSUMER)
    receive(product: Product, offset: long, partition: int, topic: string, kafkaConsumer: Consumer<any, any>): void { // <2>
        // process product record

        // commit offsets
        kafkaConsumer.commitSync(new Map([[ // <3>
            new TopicPartition(topic, partition),
            new OffsetAndMetadata(offset + 1, "my metadata")
        ]]));
    }
}
// end::clazz[]
