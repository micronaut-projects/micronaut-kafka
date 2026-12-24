import { KafkaClient } from "java:io.micronaut.configuration.kafka.annotation";
import { Requires } from "java:io.micronaut.context.annotation";
import { Async, ExecuteOn } from "java:io.micronaut.scheduling.annotation";
import { Singleton } from "java:jakarta.inject";
import { Producer, ProducerRecord } from "java:org.apache.kafka.clients.producer";

@Requires({ property: "spec.name", value: "TransactionalProducerTest" })
// tag::clazz[]
@Singleton
export class TransactionalProducer {

    constructor(@KafkaClient({ id: "my-client", transactionalId: "my-tx-id" })
                private readonly producer: Producer<string, string>) { // <1>
    }

    @Async("kafka-transactions") // <2>
    @ExecuteOn("kafka-transactions")
    async send(message: string): Promise<void> {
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
