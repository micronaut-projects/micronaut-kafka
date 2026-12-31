import { KafkaListener, OffsetReset, OffsetStrategy, Topic } from "java:io.micronaut.configuration.kafka.annotation";
import { Requires } from "java:io.micronaut.context.annotation";
import { TaskExecutors } from "java:io.micronaut.scheduling";
import { ExecuteOn } from "java:io.micronaut.scheduling.annotation";
import { Consumer, ConsumerRecord, ConsumerRecords, OffsetAndMetadata } from "java:org.apache.kafka.clients.consumer";
import { TopicPartition } from "java:org.apache.kafka.common";
import { Book } from "../Book";

@Requires({ property: "spec.name", value: "BatchManualAckSpec" })
export class BookListener {

    // tag::method[]
    @KafkaListener({ offsetReset: OffsetReset.EARLIEST, offsetStrategy: OffsetStrategy.DISABLED, batch: true }) // <1>
    @Topic("all-the-books")
    @ExecuteOn(TaskExecutors.MESSAGE_CONSUMER)
    receive(records: ConsumerRecord<string, Book>[], kafkaConsumer: Consumer<any, any>): void { // <2>

        for (const record of records) { // <3>

            // process the book
            const book = record.value();

            // commit offsets
            const topic = record.topic();
            const partition = record.partition();
            const offset = record.offset(); // <4>

            kafkaConsumer.commitSync(new Map([[ // <5>
                new TopicPartition(topic, partition),
                new OffsetAndMetadata(offset + 1, "my metadata")
            ]]));
        }
    }
    // end::method[]

    // tag::consumerRecords[]
    @KafkaListener({ offsetReset: OffsetReset.EARLIEST, offsetStrategy: OffsetStrategy.DISABLED, batch: true }) // <1>
    @Topic("all-the-books")
    @ExecuteOn(TaskExecutors.MESSAGE_CONSUMER)
    receiveConsumerRecords(consumerRecords: ConsumerRecords<string, Book>, kafkaConsumer: Consumer<any, any>): void { // <2>

        for (const partition of consumerRecords.partitions()) { // <3>
            let offset = Number.MIN_SAFE_INTEGER;

            // process partition records
            for (const record of consumerRecords.records(partition)) { // <4>

                // process the book
                const book = record.value();

                // keep last offset
                offset = record.offset(); // <5>
            }

            // commit partition offset
            kafkaConsumer.commitSync(new Map([[ // <6>
                partition,
                new OffsetAndMetadata(offset + 1, "my metadata")
            ]]));
        }
    }
    // end::consumerRecords[]
}
