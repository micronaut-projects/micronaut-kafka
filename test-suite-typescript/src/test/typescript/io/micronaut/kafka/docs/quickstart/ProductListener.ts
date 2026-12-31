// tag::imports[]
import { KafkaKey, KafkaListener, OffsetReset, Topic } from "java:io.micronaut.configuration.kafka.annotation";
// end::imports[]
import { Requires } from "java:io.micronaut.context.annotation";

@Requires({ property: "spec.name", value: "QuickstartTest" })
// tag::clazz[]
@KafkaListener({ offsetReset: OffsetReset.EARLIEST }) // <1>
export class ProductListener {

    @Topic("my-products") // <2>
    receive(@KafkaKey brand: string, name: string): void { // <3>
        console.info(`Got Product - ${name} by ${brand}`);
    }
}
// end::clazz[]
