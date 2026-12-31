import { KafkaListener } from "java:io.micronaut.configuration.kafka.annotation";
import { Requires } from "java:io.micronaut.context.annotation";

@Requires({ property: "spec.name", value: "ConfigProductListenerTest" })
// tag::annotation[]
@KafkaListener({ groupId: "myGroup" })
// end::annotation[]
export class ConsumerGroupIdListener {
    // define topic listeners
}
