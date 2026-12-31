import { KafkaClient } from "java:io.micronaut.configuration.kafka.annotation";
import { Prototype, Requires } from "java:io.micronaut.context.annotation";

@Requires({ property: "spec.name", value: "RandomTransactionalIdClientTest" })
// tag::clazz[]
@Prototype
@KafkaClient({ id: "my-client", transactionalId: "my-tx-id-${random.uuid}" })
export abstract class RandomTransactionalIdClient {
    // define client API
}
// end::clazz[]
