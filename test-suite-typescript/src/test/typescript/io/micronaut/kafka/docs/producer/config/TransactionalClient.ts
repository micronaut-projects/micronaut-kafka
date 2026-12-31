import { KafkaClient } from "java:io.micronaut.configuration.kafka.annotation";
import { Requires } from "java:io.micronaut.context.annotation";

@Requires({ property: "spec.name", value: "TransactionalClientTest" })
// tag::clazz[]
@KafkaClient({ id: "my-client", transactionalId: "my-tx-id" })
export abstract class TransactionalClient {
    // define client API
}
// end::clazz[]
