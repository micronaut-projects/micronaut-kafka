// tag::imports[]
import { KafkaClient } from "java:io.micronaut.configuration.kafka.annotation";
import { MessageHeader } from "java:io.micronaut.messaging.annotation";
// end::imports[]

// tag::clazz[]
@KafkaClient({ id: "product-client" })
@MessageHeader({ name: "X-Token", value: "${my.application.token}" })
export abstract class ProductClient {
    // define client API
}
// end::clazz[]
