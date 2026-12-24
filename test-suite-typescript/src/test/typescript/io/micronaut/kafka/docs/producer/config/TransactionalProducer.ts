import { KafkaClient } from "java:io.micronaut.configuration.kafka.annotation";
import { Requires } from "java:io.micronaut.context.annotation";
import { OneObject } from "java:io.micronaut.context.typescript";
import { Singleton } from "java:jakarta.inject";
import { Producer, ProducerRecord } from "java:org.apache.kafka.clients.producer";

@Requires({ property: "spec.name", value: "TransactionalProducerTest" })
// tag::clazz[]
@OneObject // <1>
@Singleton
export class TransactionalProducer {

    constructor(@KafkaClient({ id: "my-client", transactionalId: "my-tx-id" })
                private readonly producer: Producer<string, string>) { // <2>
    }

    send(message: string): void {
        this.producer.beginTransaction(); // <3>
        try {
            this.producer.send(new ProducerRecord("messages", message));
            this.producer.commitTransaction(); // <4>
        } catch (e) {
            this.producer.abortTransaction(); // <5>
            throw e;
        }
    }
}
// end::clazz[]
