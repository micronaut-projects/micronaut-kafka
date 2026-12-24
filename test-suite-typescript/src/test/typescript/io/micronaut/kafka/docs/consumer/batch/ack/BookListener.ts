import { KafkaListener, OffsetReset, OffsetStrategy, Topic } from "java:io.micronaut.configuration.kafka.annotation";
import { Requires } from "java:io.micronaut.context.annotation";
import { Acknowledgement } from "java:io.micronaut.messaging";
import { TaskExecutors } from "java:io.micronaut.scheduling";
import { ExecuteOn } from "java:io.micronaut.scheduling.annotation";
import { Book } from "../Book";

@Requires({ property: "spec.name", value: "BatchManualAckSpec" })
export class BookListener {

    // tag::method[]
    @KafkaListener({ offsetReset: OffsetReset.EARLIEST, offsetStrategy: OffsetStrategy.DISABLED, batch: true }) // <1>
    @Topic("all-the-books")
    @ExecuteOn(TaskExecutors.MESSAGE_CONSUMER)
    receive(books: Book[], acknowledgement: Acknowledgement): void { // <2>

        // process the books

        acknowledgement.ack(); // <3>
    }
    // end::method[]
}
