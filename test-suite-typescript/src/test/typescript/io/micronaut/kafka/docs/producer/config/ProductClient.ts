// tag::imports[]
import { KafkaClient } from "java:io.micronaut.configuration.kafka.annotation";
import { Property } from "java:io.micronaut.context.annotation";
import { ProducerConfig } from "java:org.apache.kafka.clients.producer";
// end::imports[]
import { Requires } from "java:io.micronaut.context.annotation";

@Requires({ property: "spec.name", value: "ProductClientTest" })
// tag::clazz[]
@KafkaClient({
    id: "product-client",
    acks: KafkaClient.Acknowledge.ALL,
    properties: Property({ name: ProducerConfig.RETRIES_CONFIG, value: "5" })
})
export abstract class ProductClient {
    // define client API
}
// end::clazz[]
