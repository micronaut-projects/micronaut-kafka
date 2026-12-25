package io.micronaut.kafka.docs.consumer.batch.manual;

import io.micronaut.configuration.kafka.annotation.KafkaListener;
import io.micronaut.configuration.kafka.annotation.Topic;
import io.micronaut.context.annotation.Requires;
import io.micronaut.kafka.docs.consumer.batch.Book;
import jakarta.inject.Singleton;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;

import java.util.Collections;
import java.util.List;

import static io.micronaut.configuration.kafka.annotation.OffsetReset.EARLIEST;
import static io.micronaut.configuration.kafka.annotation.OffsetStrategy.DISABLED;

@Requires(property = "spec.name", value = "BatchManualAckSpec")
@Singleton
class BookListener {

    // tag::method[]
    @KafkaListener(offsetReset = EARLIEST, offsetStrategy = DISABLED, batch = true) // <1>
    @Topic("all-the-books")
    public void receive(List<ConsumerRecord<String, Book>> records, Consumer kafkaConsumer) { // <2>

        for (int i = 0; i < records.size(); i++) {
            ConsumerRecord<String, Book> record = records.get(i); // <3>

            // process the book
            Book book = record.value();

            // commit offsets
            String topic = record.topic();
            int partition = record.partition();
            long offset = record.offset(); // <4>

            kafkaConsumer.commitSync(Collections.singletonMap( // <5>
                new TopicPartition(topic, partition),
                new OffsetAndMetadata(offset + 1, "my metadata")
            ));

        }
    }
    // end::method[]

    // tag::consumerRecords[]
    @KafkaListener(offsetReset = EARLIEST, offsetStrategy = DISABLED, batch = true) // <1>
    @Topic("all-the-books")
    public void receiveConsumerRecords(ConsumerRecords<String, Book> consumerRecords, Consumer kafkaConsumer) { // <2>
        for (TopicPartition partition : consumerRecords.partitions()) { // <3>
            long offset = Long.MIN_VALUE;
            // process partition records
            for (ConsumerRecord<String, Book> record : consumerRecords.records(partition)) { // <4>
                // process the book
                Book book = record.value();
                // keep last offset
                offset = record.offset(); // <5>
            }

            // commit partition offset
            kafkaConsumer.commitSync(Collections.singletonMap( // <6>
                partition,
                new OffsetAndMetadata(offset + 1, "my metadata")
            ));
        }
    }
    // end::consumerRecords[]
}
