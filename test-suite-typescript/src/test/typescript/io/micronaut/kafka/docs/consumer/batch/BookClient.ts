import { KafkaClient, Topic } from "java:io.micronaut.configuration.kafka.annotation";
import { Requires } from "java:io.micronaut.context.annotation";
import { RecordMetadata } from "java:org.apache.kafka.clients.producer";
import { provided } from "micronaut";
import { Book } from "./Book";

@Requires({ property: "spec.name", value: "BookListenerTest" })
// tag::clazz[]
@KafkaClient({ batch: true })
export abstract class BookClient {
// end::clazz[]

    // tag::lists[]
    @Topic("books")
    sendList(books: Book[]): Promise<void> { return provided(); }
    // end::lists[]

    // tag::reactive[]
    @Topic("books")
    send(books: Book[]): AsyncIterable<RecordMetadata> { return provided(); }
    // end::reactive[]

    // tag::flux[]
    @Topic("books")
    sendStream(books: AsyncIterable<Book>): AsyncIterable<RecordMetadata> { return provided(); }
    // end::flux[]
}
