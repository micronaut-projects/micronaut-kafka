import { KafkaClient, KafkaKey, Topic } from "java:io.micronaut.configuration.kafka.annotation";
import { Requires } from "java:io.micronaut.context.annotation";
import { TaskExecutors } from "java:io.micronaut.scheduling";
import { RecordMetadata } from "java:org.apache.kafka.clients.producer";
import { provided } from "micronaut";
import { Book } from "./Book";

@Requires({ property: "spec.name", value: "BookClientTest" })
// tag::clazz[]
@KafkaClient({ value: "product-client", executor: TaskExecutors.BLOCKING })
export abstract class BookClient {
// end::clazz[]

    // tag::mono[]
    @Topic("my-books")
    sendBook(@KafkaKey author: string, book: Book): Promise<Book> { return provided(); }
    // end::mono[]

    // tag::flux[]
    @Topic("my-books")
    sendBooks(@KafkaKey author: string, books: AsyncIterable<Book>): AsyncIterable<RecordMetadata> { return provided(); }
    // end::flux[]
}
