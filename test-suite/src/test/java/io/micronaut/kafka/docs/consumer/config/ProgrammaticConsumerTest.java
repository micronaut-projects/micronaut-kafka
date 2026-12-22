package io.micronaut.kafka.docs.consumer.config;

import io.micronaut.configuration.kafka.ConsumerRegistrar;
import io.micronaut.configuration.kafka.annotation.OffsetStrategy;
import io.micronaut.context.ApplicationContext;
import io.micronaut.testcontainers.kafka.Kafka;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.CooperativeStickyAssignor;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;

class ProgrammaticConsumerTest {

    @Test
    void consumeAtRuntime() throws Exception {
        var properties = Kafka.getProperties();
        String servers = properties.get("kafka.bootstrap.servers");
        var values = new LinkedBlockingQueue<String>();
        try (var context = ApplicationContext.run(Map.copyOf(properties));
             var producer = new KafkaProducer<>(Map.of("bootstrap.servers", servers), new StringSerializer(), new StringSerializer())) {
            producer.send(new ProducerRecord<>("runtime-orders", "order-1")).get(30, TimeUnit.SECONDS);
            listen(context.getBean(ConsumerRegistrar.class), servers, "runtime-orders", "billing",
                record -> values.add(record.value()));
            assertEquals("order-1", values.poll(30, TimeUnit.SECONDS));
        }
    }

    // tag::register[]
    void listen(ConsumerRegistrar registrar, String servers, String topic, String groupId,
                Consumer<ConsumerRecord<String, String>> callback) {
        var config = Map.<String, Object>of(
            ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, servers,
            ConsumerConfig.GROUP_ID_CONFIG, groupId,
            ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG, CooperativeStickyAssignor.class.getName(),
            ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
            ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false
        );
        var consumer = new KafkaConsumer<>(config, new StringDeserializer(), new StringDeserializer());
        try {
            var registration = new ConsumerRegistrar.RegistrationContext<>(groupId + "-" + topic, consumer,
                topic, OffsetStrategy.SYNC_PER_RECORD, callback);
            registrar.register(registration.withConfiguration(config));
        } catch (RuntimeException e) {
            consumer.close();
            throw e;
        }
    }
    // end::register[]
}
