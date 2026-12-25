package io.micronaut.configuration.kafka.annotation

import io.micronaut.configuration.kafka.AbstractKafkaContainerSpec
import io.micronaut.configuration.kafka.KafkaMessage
import io.micronaut.configuration.kafka.exceptions.KafkaListenerException
import io.micronaut.configuration.kafka.exceptions.KafkaListenerExceptionHandler
import io.micronaut.configuration.kafka.serde.SerdeRegistry
import io.micronaut.context.annotation.Requires
import io.micronaut.messaging.annotation.SendTo
import jakarta.inject.Singleton
import org.apache.kafka.clients.admin.AdminClient
import org.apache.kafka.clients.admin.AdminClientConfig
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.clients.consumer.ConsumerRecords
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.serialization.Deserializer
import org.apache.kafka.common.serialization.Serde
import org.apache.kafka.common.serialization.Serdes
import org.apache.kafka.common.serialization.Serializer

import java.util.concurrent.CompletableFuture
import java.util.concurrent.CompletionStage
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CopyOnWriteArrayList

import static io.micronaut.configuration.kafka.annotation.ErrorStrategyValue.RETRY_ON_ERROR
import static io.micronaut.configuration.kafka.annotation.OffsetReset.EARLIEST
import static io.micronaut.configuration.kafka.annotation.OffsetStrategy.SYNC
import static io.micronaut.configuration.kafka.annotation.OffsetStrategy.SYNC_PER_RECORD

class KafkaAsyncListenerSpec extends AbstractKafkaContainerSpec {

    private static final List<String> TOPICS = ["async-order", "async-batch", "async-retry", "async-failure", "async-forward",
                                                "async-forward-many", "async-forward-batch", "async-forward-batch-messages", "sync-forward-batch-messages", "async-forwarded",
                                                "async-forward-tagged", "async-forward-empty", "async-forward-class", "forward-once", "forward-once-values", "forward-names", "async-forwarded-too"]

    @Override
    void afterKafkaStarted() {
        TOPICS.each { createTopic(it, 1, 1) }
    }

    void "the offset is committed and the next record handled once the future of the listener is complete"() {
        given:
        MyClient client = context.getBean(MyClient)
        OrderedListener listener = context.getBean(OrderedListener)

        when:
        client.send("async-order", "k", "first")
        client.send("async-order", "k", "second")

        then:
        conditions.eventually {
            assert listener.received == ["first"]
        }

        when: "there is time to commit it and to handle the other one"
        sleep(1000)

        then:
        listener.received == ["first"]
        committed("async-order-group", "async-order") == null

        when:
        listener.done.complete(null)

        then:
        conditions.eventually {
            assert listener.received == ["first", "second"]
            assert committed("async-order-group", "async-order") == 2
        }
    }

    void "the offsets of a batch are committed once the future of the listener is complete"() {
        given:
        MyClient client = context.getBean(MyClient)
        BatchListener listener = context.getBean(BatchListener)

        when:
        client.send("async-batch", "k", "first")

        then:
        conditions.eventually {
            assert listener.received == ["first"]
        }

        when: "there is time to commit it"
        sleep(1000)

        then:
        committed("async-batch-group", "async-batch") == null

        when:
        listener.done.complete(null)

        then:
        conditions.eventually {
            assert committed("async-batch-group", "async-batch") == 1
        }
    }

    void "a record is retried if the future of the listener fails"() {
        when:
        context.getBean(MyClient).send("async-retry", "k", "value")

        then:
        conditions.eventually {
            assert context.getBean(RetryListener).received == ["value", "value"]
        }
    }

    void "a future that fails is handled as an exception of the listener"() {
        given:
        FailingListener listener = context.getBean(FailingListener)

        when:
        context.getBean(MyClient).send("async-failure", "k", "value")

        then:
        conditions.eventually {
            assert listener.errors.size() == 1
            assert listener.errors[0].cause instanceof IOException
            assert listener.errors[0].cause.message == "boom value"
        }
    }

    void "what the future completes with is forwarded"() {
        given:
        MyClient client = context.getBean(MyClient)
        ForwardedListener forwarded = context.getBean(ForwardedListener)

        when:
        client.send("async-forward", "k", "one")
        client.send("async-forward-many", "k", "many")
        client.send("async-forward-tagged", "k", "none")
        client.send("async-forward-tagged", "k", "tagged")
        client.send("async-forward-empty", "k", "empty")
        client.send("async-forward-class", "k", "class")
        client.send("forward-names", "k", "name")
        client.send("forward-once", "k", "once")
        client.send("forward-once-values", "k", "value")
        client.send("async-forward-batch", "k", "batch")
        client.send("async-forward-batch-messages", "k", "async")
        client.send("sync-forward-batch-messages", "k", "sync")

        then:
        conditions.eventually {
            // the body of a KafkaMessage is written as JSON
            assert forwarded.received as Set == ["ONE", '"many-1"', '"many-2"', "BATCH", '"async-message"', '"sync-message"', '"tagged-1"', '"once-1"', "[]", '["value-1","value-2"]', '"class-1"', '"class-2"', "name-1|name-2"] as Set
            // an empty list of messages sends none, and what can be iterated once is sent to both topics
            assert forwarded.received.size() == 14
            assert forwarded.topicsOfOnce.sort(false) == ["async-forwarded", "async-forwarded-too"]
            // each message has its own key
            assert forwarded.keys['"class-1"'] == "k1"
            assert forwarded.keys['"class-2"'] == "k2"
        }
    }

    private Long committed(String group, String topic) {
        try (AdminClient admin = AdminClient.create([(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG): bootstrapServers] as Map<String, Object>)) {
            return admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get()[new TopicPartition(topic, 0)]?.offset()
        }
    }

    @Requires(property = "spec.name", value = "KafkaAsyncListenerSpec")
    @KafkaClient
    static interface MyClient {
        void send(@Topic String topic, @KafkaKey String key, String value)
    }

    @Requires(property = "spec.name", value = "KafkaAsyncListenerSpec")
    @KafkaListener(groupId = "async-order-group", offsetReset = EARLIEST, offsetStrategy = SYNC_PER_RECORD)
    static class OrderedListener {

        List<String> received = new CopyOnWriteArrayList<>()
        CompletableFuture<Void> done = new CompletableFuture<>()

        @Topic("async-order")
        CompletionStage<Void> receive(String value) {
            received.add(value)
            return done
        }
    }

    @Requires(property = "spec.name", value = "KafkaAsyncListenerSpec")
    @KafkaListener(groupId = "async-batch-group", offsetReset = EARLIEST, offsetStrategy = SYNC, batch = true)
    static class BatchListener {

        List<String> received = new CopyOnWriteArrayList<>()
        CompletableFuture<Void> done = new CompletableFuture<>()

        @Topic("async-batch")
        CompletionStage<Void> receive(List<String> values) {
            received.addAll(values)
            return done
        }
    }

    @Requires(property = "spec.name", value = "KafkaAsyncListenerSpec")
    @KafkaListener(groupId = "async-retry-group", offsetReset = EARLIEST,
        errorStrategy = @ErrorStrategy(value = RETRY_ON_ERROR, retryCount = 3, retryDelay = "10ms", exceptionTypes = IOException))
    static class RetryListener {

        List<String> received = new CopyOnWriteArrayList<>()

        @Topic("async-retry")
        CompletionStage<Void> receive(String value) {
            received.add(value)
            return received.size() > 1 ? CompletableFuture.completedFuture(null) : CompletableFuture.failedFuture(new IOException("boom"))
        }
    }

    @Requires(property = "spec.name", value = "KafkaAsyncListenerSpec")
    @KafkaListener(groupId = "async-failure-group", offsetReset = EARLIEST)
    static class FailingListener implements KafkaListenerExceptionHandler {

        List<KafkaListenerException> errors = new CopyOnWriteArrayList<>()

        @Topic("async-failure")
        CompletionStage<Void> receive(String value) {
            return CompletableFuture.runAsync { throw new IOException("boom " + value) }
        }

        @Override
        void handle(KafkaListenerException exception) {
            errors.add(exception)
        }
    }

    @Requires(property = "spec.name", value = "KafkaAsyncListenerSpec")
    @KafkaListener(groupId = "async-forward-group", offsetReset = EARLIEST)
    static class ForwardingListener {

        @Topic("async-forward")
        @SendTo("async-forwarded")
        CompletableFuture<String> one(String value) {
            return CompletableFuture.supplyAsync { value.toUpperCase() }
        }

        @Topic("async-forward-many")
        @SendTo("async-forwarded")
        CompletableFuture<List<KafkaMessage<String, String>>> many(@KafkaKey String key, String value) {
            return CompletableFuture.supplyAsync {
                (1..2).collect { KafkaMessage.Builder.<String, String> withBody(value + "-" + it).key(key).build() }
            }
        }

        @Topic("async-forward-tagged")
        @SendTo("async-forwarded")
        TaggedFuture<String> tagged(@KafkaKey String key, String value) {
            TaggedFuture<String> future = new TaggedFuture<>()
            future.complete(value == "none" ? [] : [KafkaMessage.Builder.<String, String> withBody(value + "-1").key(key).build()])
            return future
        }

        // a list that is no list of messages is sent as it is, also an empty one
        @Topic("async-forward-empty")
        @SendTo("async-forwarded")
        NamesFuture empty(String value) {
            NamesFuture future = new NamesFuture()
            future.complete([])
            return future
        }

        // the class says that it is a list of messages. The keys of messages are written as the key of the record is.
        @Topic("async-forward-class")
        @SendTo("async-forwarded")
        CompletableFuture<Messages> messages(@KafkaKey String key, String value) {
            Messages messages = new Messages()
            (1..2).each { messages.add(KafkaMessage.Builder.<String, String> withBody(value + "-" + it).key("k" + it).build()) }
            return CompletableFuture.completedFuture(messages)
        }

        // a class with a serializer of its own
        @Topic("forward-names")
        @SendTo("async-forwarded")
        Iterable<Object> names(String value) {
            return new Names([value + "-1", value + "-2"])
        }

        @Topic("forward-once")
        @SendTo(["async-forwarded", "async-forwarded-too"])
        Iterable<KafkaMessage<String, String>> once(@KafkaKey String key, String value) {
            Iterator<KafkaMessage<String, String>> messages = [KafkaMessage.Builder.<String, String> withBody(value + "-1").key(key).build()].iterator()
            return { messages } as Iterable<KafkaMessage<String, String>>
        }

        // values that are no messages are sent together
        @Topic("forward-once-values")
        @SendTo("async-forwarded")
        Iterable<Object> onceValues(String value) {
            Iterator<Object> values = [value + "-1", value + "-2"].iterator()
            return { values } as Iterable<Object>
        }
    }

    // the type variable is not the type of the value
    static class TaggedFuture<Tag> extends CompletableFuture<List<KafkaMessage<String, String>>> {
    }

    static class Messages extends ArrayList<KafkaMessage<String, String>> {
    }

    static class Names implements Iterable<Object> {

        private final List<Object> names

        Names(List<Object> names) {
            this.names = names
        }

        @Override
        Iterator<Object> iterator() {
            return names.iterator()
        }
    }

    @Requires(property = "spec.name", value = "KafkaAsyncListenerSpec")
    @Singleton
    static class NamesSerdeRegistry implements SerdeRegistry {

        @Override
        <T> Serde<T> getSerde(Class<T> type) {
            if (type == Messages) {
                // which no message in it can be written with
                return Serdes.serdeFrom({ String topic, Messages messages -> new byte[messages.size()] } as Serializer<Messages>,
                    { String topic, byte[] data -> new Messages() } as Deserializer<Messages>) as Serde<T>
            }
            if (type == KafkaMessage) {
                // which the body of no message can be written with
                return Serdes.serdeFrom({ String topic, KafkaMessage message -> new byte[0] } as Serializer<KafkaMessage>,
                    { String topic, byte[] data -> null } as Deserializer<KafkaMessage>) as Serde<T>
            }
            if (type != Names) {
                return null
            }
            Serializer<Names> serializer = { String topic, Names names -> names.join("|").bytes } as Serializer<Names>
            Deserializer<Names> deserializer = { String topic, byte[] data -> new Names(new String(data).split("[|]") as List) } as Deserializer<Names>
            return Serdes.serdeFrom(serializer, deserializer) as Serde<T>
        }

        @Override
        int getOrder() {
            return HIGHEST_PRECEDENCE
        }
    }

    static class NamesFuture extends CompletableFuture<List<String>> {
    }

    @Requires(property = "spec.name", value = "KafkaAsyncListenerSpec")
    @KafkaListener(groupId = "async-forward-batch-group", offsetReset = EARLIEST, batch = true)
    static class BatchForwardingListener {

        @Topic("async-forward-batch")
        @SendTo("async-forwarded")
        CompletableFuture<List<String>> receive(List<String> values) {
            return CompletableFuture.supplyAsync { values*.toUpperCase() }
        }

        @Topic("async-forward-batch-messages")
        @SendTo("async-forwarded")
        CompletableFuture<List<KafkaMessage<String, String>>> receiveAsync(ConsumerRecords<String, String> records) {
            return CompletableFuture.supplyAsync { messages(records) }
        }

        @Topic("sync-forward-batch-messages")
        @SendTo("async-forwarded")
        List<KafkaMessage<String, String>> receiveSync(ConsumerRecords<String, String> records) {
            return messages(records)
        }

        private static List<KafkaMessage<String, String>> messages(ConsumerRecords<String, String> records) {
            return records.collect { KafkaMessage.Builder.<String, String> withBody(it.value() + "-message").key(it.key()).build() }
        }
    }

    @Requires(property = "spec.name", value = "KafkaAsyncListenerSpec")
    @KafkaListener(groupId = "async-forwarded-group", offsetReset = EARLIEST)
    static class ForwardedListener {

        List<String> received = new CopyOnWriteArrayList<>()
        List<String> topicsOfOnce = new CopyOnWriteArrayList<>()
        Map<String, String> keys = new ConcurrentHashMap<>()

        @Topic(["async-forwarded", "async-forwarded-too"])
        void receive(ConsumerRecord<String, String> record) {
            keys.put(record.value(), record.key())
            received.add(record.value())
            if (record.value() == '"once-1"') {
                topicsOfOnce.add(record.topic())
            }
        }
    }
}
