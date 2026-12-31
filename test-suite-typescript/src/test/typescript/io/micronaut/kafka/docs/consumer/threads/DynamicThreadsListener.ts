import { KafkaListener } from "java:io.micronaut.configuration.kafka.annotation";
import { Requires } from "java:io.micronaut.context.annotation";

@Requires({ property: "spec.name", value: "DynamicThreadsListenerTest" })
// tag::annotation[]
@KafkaListener({ groupId: "myGroup", threadsValue: "${my.thread.count}" })
// end::annotation[]
export class DynamicThreadsListener {
    // define API
}
