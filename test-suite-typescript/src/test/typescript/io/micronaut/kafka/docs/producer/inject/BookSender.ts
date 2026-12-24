import { Requires } from "java:io.micronaut.context.annotation";
// tag::imports[]
import { KafkaClient } from "java:io.micronaut.configuration.kafka.annotation";
import { Singleton } from "java:jakarta.inject";
import { Future } from "java:java.util.concurrent";
import { Producer, ProducerRecord, RecordMetadata } from "java:org.apache.kafka.clients.producer";
import { Book } from "./Book";
// end::imports[]

@Requires({ property: "spec.name", value: "BookSenderTest" })
// tag::clazz[]
@Singleton
export class BookSender {

    constructor(@KafkaClient("book-producer")
                private readonly kafkaProducer: Producer<string, Book>) { // <1>
    }

    send(author: string, book: Book): Future<RecordMetadata> {
        return this.kafkaProducer.send(new ProducerRecord("books", author, book)); // <2>
    }
}
// end::clazz[]
