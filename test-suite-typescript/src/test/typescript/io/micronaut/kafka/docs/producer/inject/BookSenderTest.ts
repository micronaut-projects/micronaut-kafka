import { ApplicationContext } from "java:io.micronaut.context";
import { Property } from "java:io.micronaut.context.annotation";
import { TaskExecutors } from "java:io.micronaut.scheduling";
import { ExecuteOn } from "java:io.micronaut.scheduling.annotation";
import { MicronautTest } from "java:io.micronaut.test.extensions.junit5.annotation";
import { Inject } from "java:jakarta.inject";
import { Assertions, Test } from "java:org.junit.jupiter.api";
import { Book } from "./Book";
import { BookSender } from "./BookSender";

@MicronautTest({ environments: ["kafka"] })
@Property({ name: "spec.name", value: "BookSenderTest" })
export class BookSenderTest {
    @Inject private readonly ctx!: ApplicationContext;

    // tag::test[]
    @Test
    @ExecuteOn(TaskExecutors.BLOCKING) // <1>
    testBookSender(): void {
        const bookSender = this.ctx.getBean(BookSender); // <2>
        const book = new Book("The Stand");
        const stephenKing = bookSender.send("Stephen King", book);
        const recordMetadata = stephenKing.get();
        Assertions.assertEquals("books", recordMetadata.topic());
    }
    // end::test[]
}
