import { KafkaListener } from "java:io.micronaut.configuration.kafka.annotation";
import { Requires } from "java:io.micronaut.context.annotation";

@Requires({ property: "spec.name", value: "ScalingThreadsListenerTest" })
// tag::annotation[]
@KafkaListener({ groupId: "myGroup", threads: 10 })
// end::annotation[]
export class ScalingThreadsListener {
    // define API
}
