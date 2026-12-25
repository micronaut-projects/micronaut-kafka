import { KafkaClient } from "java:io.micronaut.configuration.kafka.annotation";
import { Requires } from "java:io.micronaut.context.annotation";

@Requires({ property: "spec.name", value: "ClientIdClientTest" })
// tag::annotation[]
@KafkaClient("product-client")
// end::annotation[]
export abstract class ClientIdClient {
    // define client API
}
