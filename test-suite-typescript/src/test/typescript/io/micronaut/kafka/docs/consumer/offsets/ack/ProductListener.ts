import { KafkaListener, OffsetReset, OffsetStrategy, Topic } from "java:io.micronaut.configuration.kafka.annotation";
import { Requires } from "java:io.micronaut.context.annotation";
import { Acknowledgement } from "java:io.micronaut.messaging";
import { TaskExecutors } from "java:io.micronaut.scheduling";
import { ExecuteOn } from "java:io.micronaut.scheduling.annotation";
import { Product } from "../../../Product";

@Requires({ property: "spec.name", value: "AckProductListenerTest" })
// tag::clazz[]
@KafkaListener({ offsetReset: OffsetReset.EARLIEST, offsetStrategy: OffsetStrategy.DISABLED }) // <1>
export class ProductListener {

    @Topic("awesome-products")
    @ExecuteOn(TaskExecutors.MESSAGE_CONSUMER)
    receive(product: Product, acknowledgement: Acknowledgement): void { // <2>
        // process product record

        acknowledgement.ack(); // <3>
    }
}
// end::clazz[]
