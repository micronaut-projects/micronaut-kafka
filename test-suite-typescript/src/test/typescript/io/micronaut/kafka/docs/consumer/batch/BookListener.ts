// tag::imports[]
import { KafkaListener, Topic } from "java:io.micronaut.configuration.kafka.annotation";
import { Book } from "./Book";
// end::imports[]
import { Requires } from "java:io.micronaut.context.annotation";

@Requires({ property: "spec.name", value: "BatchBookListenerTest" })
// tag::clazz[]
@KafkaListener({ batch: true }) // <1>
export class BookListener {
// end::clazz[]

    // tag::method[]
    @Topic("all-the-books")
    receiveList(books: Book[]): void { // <2>
        for (const book of books) {
            console.info(`Got Book = ${book.title}`); // <3>
        }
    }
    // end::method[]

    // tag::reactive[]
    @Topic("all-the-books")
    async *receiveStream(books: AsyncIterable<Book>): AsyncIterable<Book> {
        for await (const book of books) {
            console.info(`Got Book = ${book.title}`);
            yield book;
        }
    }
    // end::reactive[]
//tag::endclazz[]
}
//end::endclazz[]
