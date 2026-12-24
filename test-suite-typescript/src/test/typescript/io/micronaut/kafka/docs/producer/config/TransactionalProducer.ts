import { KafkaClient } from "java:io.micronaut.configuration.kafka.annotation";
import { Requires } from "java:io.micronaut.context.annotation";
import { Singleton } from "java:jakarta.inject";
import { Producer, ProducerRecord } from "java:org.apache.kafka.clients.producer";

@Requires({ property: "spec.name", value: "TransactionalProducerTest" })
// tag::clazz[]
@Singleton
export class TransactionalProducer {

    constructor(@KafkaClient({ id: "my-client", transactionalId: "my-tx-id" })
                private readonly producer: Producer<string, string>) { // <1>
    }

    send(message: string): void {
        try {
            this.producer.beginTransaction(); // <2>
            this.producer.send(new ProducerRecord("messages", message));
            this.producer.commitTransaction(); // <3>
        } catch (e) {
            this.producer.abortTransaction(); // <4>
            throw e;
        }
    }
}
// end::clazz[]
