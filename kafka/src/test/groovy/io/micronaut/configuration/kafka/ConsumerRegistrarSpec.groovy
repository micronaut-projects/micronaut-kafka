package io.micronaut.configuration.kafka

import io.micronaut.configuration.kafka.ConsumerRegistrar.RegistrationContext
import io.micronaut.configuration.kafka.annotation.KafkaListener
import io.micronaut.configuration.kafka.annotation.OffsetStrategy
import io.micronaut.configuration.kafka.annotation.Topic
import io.micronaut.configuration.kafka.event.KafkaConsumerSubscribedEvent
import io.micronaut.context.ApplicationContext
import io.micronaut.context.annotation.Replaces
import io.micronaut.context.annotation.Requires
import io.micronaut.core.propagation.PropagatedContext
import io.micronaut.core.propagation.PropagatedContextElement
import io.micronaut.inject.qualifiers.Qualifiers
import io.micronaut.runtime.event.annotation.EventListener
import io.micronaut.scheduling.TaskExecutors
import io.micronaut.scheduling.instrument.InstrumentedExecutorService
import jakarta.inject.Singleton
import org.apache.kafka.clients.consumer.Consumer
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.clients.consumer.CooperativeStickyAssignor
import org.apache.kafka.clients.consumer.MockConsumer
import org.apache.kafka.clients.consumer.RangeAssignor
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.serialization.Deserializer
import org.jspecify.annotations.Nullable
import spock.lang.AutoCleanup
import spock.lang.Specification
import spock.util.concurrent.PollingConditions

import java.util.concurrent.CompletableFuture
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.CountDownLatch
import java.util.concurrent.ExecutionException
import java.util.concurrent.ExecutorService
import java.util.concurrent.Executors
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.RejectedExecutionException
import java.util.concurrent.SynchronousQueue
import java.util.concurrent.ThreadPoolExecutor
import java.util.concurrent.TimeUnit

class ConsumerRegistrarSpec extends Specification {

    @AutoCleanup
    ApplicationContext context = ApplicationContext.run([
        'spec.name': 'ConsumerRegistrarSpec',
        'kafka.enabled': true,
        'kafka.health.enabled': false
    ])
    ConsumerRegistrar registrar = context.getBean(ConsumerRegistrar)
    ConsumerRegistry registry = context.getBean(ConsumerRegistry)
    MockConsumer<String, String> consumer = new MockConsumer<>("earliest")
    TopicPartition partition = new TopicPartition("orders", 0)

    void enqueueRecords(int count) {
        consumer.schedulePollTask {
            consumer.rebalance([partition])
            consumer.updateBeginningOffsets([(partition): 0L])
            count.times { offset ->
                consumer.addRecord(new ConsumerRecord<>("orders", 0, offset, "key", "value"))
            }
        }
    }

    void "optional registration settings preserve the original context and stay out of logs"() {
        given:
        def registration = new RegistrationContext<>("billing", consumer, "orders", OffsetStrategy.AUTO, {})
        def config = ["sasl.jaas.config": "private-configuration"]

        when:
        def configured = registration.withExceptionHandler({}).withConfiguration(config)

        then:
        registration.configuration().isEmpty()
        registration.exceptionHandler() == null
        configured.configuration() == config
        configured.exceptionHandler() != null
        !configured.toString().contains("private-configuration")
    }

    void "registration rejects blank IDs and topics before taking ownership"() {
        when:
        new RegistrationContext<>(id, consumer, topic, OffsetStrategy.AUTO, {})

        then:
        thrown(IllegalArgumentException)
        !consumer.closed()

        where:
        id        | topic
        " "       | "orders"
        "billing" | ""
    }

    void "programmatic listeners use managed record delivery, commits and shutdown"() {
        given:
        enqueueRecords(1)
        def records = new LinkedBlockingQueue()

        when:
        registrar.register(new RegistrationContext<>("billing", consumer, "orders", OffsetStrategy.SYNC_PER_RECORD, { records.add(it) }))

        then:
        registry.getConsumer("billing").is(consumer)
        registry.getConsumerSubscription("billing") == ["orders"] as Set
        records.poll(5, TimeUnit.SECONDS)?.value() == "value"
        new PollingConditions(timeout: 5).eventually {
            assert consumer.committed([partition] as Set)[partition]?.offset() == 1L
        }

        when:
        context.close()

        then:
        consumer.closed()
    }

    void "a full #type polling executor rejects retries without taking ownership or filling its queue"() {
        given: 'one worker beyond the annotated listeners'
        def limited = ApplicationContext.run([
            'spec.name': 'ConsumerRegistrarSpec',
            'kafka.enabled': true,
            'kafka.health.enabled': false,
            'micronaut.executors.consumer.type': type,
            'micronaut.executors.consumer.n-threads': registry.consumerIds.size() + 1,
            'micronaut.executors.consumer.core-pool-size': registry.consumerIds.size() + 1
        ])
        def registrations = limited.getBean(ConsumerRegistrar)
        def consumers = limited.getBean(ConsumerRegistry)
        def pool = limited.getBean(ExecutorService, Qualifiers.byName(TaskExecutors.MESSAGE_CONSUMER))
        while (pool instanceof InstrumentedExecutorService) {
            pool = pool.target
        }
        def rejected = new MockConsumer<>("earliest")
        def polled = new CountDownLatch(1)
        consumer.schedulePollTask { polled.countDown() }
        registrations.register(new RegistrationContext<>("billing", consumer, "orders", OffsetStrategy.AUTO, {}))
        assert polled.await(5, TimeUnit.SECONDS)

        when:
        registrations.register(new RegistrationContext<>("shipping", rejected, "orders", OffsetStrategy.AUTO, {}))

        then:
        thrown(IllegalStateException)
        !consumers.consumerIds.contains("shipping")
        !rejected.closed()
        pool.queue.empty

        when: 'the original worker is still occupied'
        registrations.register(new RegistrationContext<>("shipping", rejected, "orders", OffsetStrategy.AUTO, {}))

        then:
        thrown(IllegalStateException)
        pool.queue.empty
        !rejected.closed()

        when: 'the worker is released and the same ID is retried'
        consumer.wakeup()
        def replacement = new MockConsumer<>("earliest")
        registrations.register(new RegistrationContext<>("shipping", replacement, "orders", OffsetStrategy.AUTO, {}))

        then:
        consumers.getConsumer("shipping").is(replacement)
        !rejected.closed()

        cleanup:
        limited.close()
        rejected.close()

        where:
        type << ['fixed', 'scheduled']
    }

    void "an executor rejecting submission leaves the runtime consumer with its caller"() {
        given:
        def executor = context.getBean(ExecutorService, Qualifiers.byName(TaskExecutors.MESSAGE_CONSUMER))
        executor.shutdown()

        when:
        registrar.register(new RegistrationContext<>("billing", consumer, "orders", OffsetStrategy.AUTO, {}))

        then:
        def failure = thrown(IllegalStateException)
        failure.cause instanceof RejectedExecutionException
        !registry.consumerIds.contains("billing")
        !consumer.closed()

        cleanup:
        consumer.close()
    }

    void "an annotated poll loop queued on the only worker during startup runs after submission returns"() {
        given:
        def pool = Executors.newSingleThreadExecutor()
        def limited = ApplicationContext.builder().properties([
            'spec.name': 'ConsumerRegistrarSpec',
            'kafka.enabled': true,
            'kafka.health.enabled': false
        ]).build()
        limited.registerSingleton(ExecutorService, pool, Qualifiers.byName(TaskExecutors.MESSAGE_CONSUMER), false)
        def polled = new CompletableFuture<Thread>()

        when: 'the executor worker starts the annotated consumers and queues their loops behind itself'
        def startup = CompletableFuture.supplyAsync({
            limited.start()
            def first = limited.getBean(Subscriptions).sources.first()
            first.schedulePollTask { polled.complete(Thread.currentThread()) }
            Thread.currentThread()
        }, pool)
        def worker = startup.get(5, TimeUnit.SECONDS)

        then:
        polled.get(5, TimeUnit.SECONDS).is(worker)
        limited.getBean(ConsumerRegistrar).shutdownGracefully().get(5, TimeUnit.SECONDS) == null
        limited.getBean(Subscriptions).sources.every { it.closed() }

        cleanup:
        limited.close()
        pool.shutdownNow()
    }

    void "a saturated executor using #policy rejects startup and preserves ownership (annotated: #annotated)"() {
        given:
        int threads = registry.consumerIds.size()
        def pool = new ThreadPoolExecutor(threads, threads, 0L, TimeUnit.MILLISECONDS,
            new SynchronousQueue<Runnable>(), policy)
        def limited = ApplicationContext.builder().properties([
            'spec.name': 'ConsumerRegistrarSpec',
            'kafka.enabled': true,
            'kafka.health.enabled': false
        ]).build()
        limited.registerSingleton(ExecutorService, pool, Qualifiers.byName(TaskExecutors.MESSAGE_CONSUMER), false)
        limited.start()
        def processor = limited.getBean(ConsumerRegistrar)

        when:
        def startup = CompletableFuture.runAsync {
            if (annotated) {
                limited.getBean(MockConsumerFactory).next = consumer
                def definition = limited.getBeanDefinition(AnnotatedListener)
                processor.process(definition, definition.getRequiredMethod("receive", String))
            } else {
                processor.register(new RegistrationContext<>("billing", consumer, "orders", OffsetStrategy.AUTO, {}))
            }
        }
        startup.get(5, TimeUnit.SECONDS)

        then:
        def failure = thrown(ExecutionException)
        failure.cause instanceof IllegalStateException
        (failure.cause.cause instanceof RejectedExecutionException) == (policy instanceof ThreadPoolExecutor.AbortPolicy)
        consumer.closed() == annotated
        processor.consumerIds.size() == threads
        processor.shutdownGracefully().get(5, TimeUnit.SECONDS) == null

        cleanup:
        if (!consumer.closed()) {
            consumer.wakeup()
        }
        limited.close()
        pool.shutdownNow()
        if (!annotated) {
            consumer.close()
        }

        where:
        annotated | policy
        true      | new ThreadPoolExecutor.CallerRunsPolicy()
        false     | new ThreadPoolExecutor.CallerRunsPolicy()
        false     | new ThreadPoolExecutor.AbortPolicy()
    }

    void "runtime listener exceptions reflect the first configured assignor (#cooperative)"() {
        given:
        enqueueRecords(1)
        def errors = new LinkedBlockingQueue()
        def config = [(ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG): strategy]

        when:
        registrar.register(new RegistrationContext<>("billing", consumer, "orders", OffsetStrategy.AUTO, {
            throw new IllegalStateException("invalid order")
        }).withConfiguration(config).withExceptionHandler { errors.add(it) })

        then:
        errors.poll(5, TimeUnit.SECONDS)?.cooperativeStickyAssignmentStrategy == cooperative

        where:
        strategy                                  | cooperative
        CooperativeStickyAssignor.name            | true
        [RangeAssignor, CooperativeStickyAssignor] | false
    }

    void "polling does not inherit the context of the operation registering the consumer"() {
        given:
        def marker = new RegistrationMarker()
        def seen = new LinkedBlockingQueue<Boolean>()

        when:
        PropagatedContext.getOrEmpty().plus(marker).propagate({
            registrar.register(new RegistrationContext<>("billing", consumer, "orders", OffsetStrategy.AUTO, {
                seen.add(PropagatedContext.getOrEmpty().find(RegistrationMarker).isPresent())
            }))
            assert PropagatedContext.getOrEmpty().find(RegistrationMarker).get().is(marker)
        } as Runnable)
        enqueueRecords(2)

        then:
        seen.poll(5, TimeUnit.SECONDS) == false
        seen.poll(5, TimeUnit.SECONDS) == false
    }

    private static class RegistrationMarker implements PropagatedContextElement {
    }

    void "a failed callback reports the error and processes the rest of the same poll"() {
        given:
        enqueueRecords(3)
        consumer.schedulePollTask {
            consumer.addRecord(new ConsumerRecord<>("orders", 0, 3L, "key", "value"))
        }
        def errors = new LinkedBlockingQueue()
        def delivered = new CopyOnWriteArrayList<Long>()
        def committedBeforeDelivery = new CopyOnWriteArrayList<Long>()

        when:
        registrar.register(new RegistrationContext<>("billing", consumer, "orders", OffsetStrategy.SYNC_PER_RECORD, { record ->
            committedBeforeDelivery.add(consumer.committed([partition] as Set)[partition]?.offset() ?: 0L)
            if (record.offset() == 0L) {
                throw new IllegalStateException("invalid order")
            }
            delivered.add(record.offset())
        }).withExceptionHandler { errors.add(it) })

        then:
        errors.poll(5, TimeUnit.SECONDS)?.cause?.message == "invalid order"
        new PollingConditions(timeout: 5).eventually {
            assert consumer.committed([partition] as Set)[partition]?.offset() == 4L
        }
        delivered == [1L, 2L, 3L]
        committedBeforeDelivery == [0L, 1L, 2L, 3L]
        errors.empty
    }

    void "a competing registration cannot subscribe or publish an event for a reserved ID"() {
        given:
        def events = context.getBean(Subscriptions)
        events.hold = consumer
        def duplicate = new MockConsumer<>("earliest")
        def first = CompletableFuture.runAsync {
            registrar.register(new RegistrationContext<>("billing", consumer, "orders", OffsetStrategy.AUTO, {}))
        }
        assert events.subscribed.await(5, TimeUnit.SECONDS)

        when:
        registrar.register(new RegistrationContext<>("billing", duplicate, "other", OffsetStrategy.AUTO, {}))

        then:
        thrown(IllegalArgumentException)
        duplicate.subscription().empty
        !events.sources.contains(duplicate)

        when:
        events.release.countDown()
        first.get(5, TimeUnit.SECONDS)
        registrar.register(new RegistrationContext<>("billing", duplicate, "other", OffsetStrategy.AUTO, {}))

        then:
        thrown(IllegalArgumentException)
        registry.getConsumer("billing").is(consumer)
        duplicate.subscription().empty
        !events.sources.contains(duplicate)

        cleanup:
        events.release.countDown()
        duplicate.close()
    }

    void "a failed subscription releases the ID for another consumer"() {
        given:
        def broken = new MockConsumer<String, String>("earliest") {
            @Override
            void subscribe(Collection<String> topics) {
                throw new IllegalStateException("subscription failed")
            }
        }

        when:
        registrar.register(new RegistrationContext<>("billing", broken, "orders", OffsetStrategy.AUTO, {}))

        then:
        thrown(IllegalStateException)
        !registry.consumerIds.contains("billing")

        when:
        registrar.register(new RegistrationContext<>("billing", consumer, "orders", OffsetStrategy.AUTO, {}))

        then:
        registry.getConsumer("billing").is(consumer)

        cleanup:
        broken.close()
    }

    void "an annotated listener skips a generated ID claimed by a runtime registration that is #state"() {
        given:
        def events = context.getBean(Subscriptions)
        int nextSequence = registry.consumerIds
            .findAll { it.startsWith("kafka-consumer-") }
            .collect { it.tokenize('-').last().toInteger() }
            .max() + 1
        String claimedId = "kafka-consumer-${nextSequence}"
        if (state == 'starting') {
            events.hold = consumer
        }
        def registration = CompletableFuture.runAsync {
            registrar.register(new RegistrationContext<>(claimedId, consumer, "orders", OffsetStrategy.AUTO, {}))
        }
        if (state == 'starting') {
            assert events.subscribed.await(5, TimeUnit.SECONDS)
        } else {
            registration.get(5, TimeUnit.SECONDS)
        }

        when:
        startAnnotatedListener()
        events.release.countDown()
        registration.get(5, TimeUnit.SECONDS)

        then:
        registry.getConsumer(claimedId).is(consumer)
        registry.getConsumerSubscription("kafka-consumer-${nextSequence + 1}") == ["annotated"] as Set

        cleanup:
        events.release.countDown()

        where:
        state << ['starting', 'registered']
    }

    void "shutdown during startup closes only framework-owned consumers (annotated: #annotated)"() {
        given:
        def events = context.getBean(Subscriptions)
        events.hold = consumer
        if (annotated) {
            context.getBean(MockConsumerFactory).next = consumer
        }
        def startup = CompletableFuture.runAsync {
            if (annotated) {
                startAnnotatedListener()
            } else {
                registrar.register(new RegistrationContext<>("billing", consumer, "orders", OffsetStrategy.AUTO, {}))
            }
        }
        assert events.subscribed.await(5, TimeUnit.SECONDS)

        when:
        registrar.shutdownGracefully().get(5, TimeUnit.SECONDS)
        events.release.countDown()
        startup.get(5, TimeUnit.SECONDS)

        then:
        def failure = thrown(ExecutionException)
        failure.cause instanceof IllegalStateException
        failure.cause.message == "Kafka consumers are shutting down"
        consumer.closed() == annotated

        cleanup:
        events.release.countDown()
        if (!annotated) {
            consumer.close()
        }

        where:
        annotated << [true, false]
    }

    private void startAnnotatedListener() {
        def definition = context.getBeanDefinition(AnnotatedListener)
        registrar.process(definition, definition.getRequiredMethod("receive", String))
    }

    @KafkaListener
    @Requires(property = "spec.name", value = "ConsumerRegistrarSpec")
    static class AnnotatedListener {
        @Topic("annotated")
        void receive(String value) {
        }
    }

    @Singleton
    @Requires(property = "spec.name", value = "ConsumerRegistrarSpec")
    static class Subscriptions {
        final List<Consumer> sources = new CopyOnWriteArrayList<>()
        final CountDownLatch subscribed = new CountDownLatch(1)
        final CountDownLatch release = new CountDownLatch(1)
        Consumer hold

        @EventListener
        void onSubscription(KafkaConsumerSubscribedEvent event) {
            sources.add(event.source)
            if (event.source.is(hold)) {
                subscribed.countDown()
                assert release.await(10, TimeUnit.SECONDS)
            }
        }
    }

    @Singleton
    @Replaces(DefaultConsumerFactory)
    @Requires(property = "spec.name", value = "ConsumerRegistrarSpec")
    static class MockConsumerFactory implements ConsumerFactory {
        MockConsumer<?, ?> next

        @Override
        <K, V> Consumer<K, V> createConsumer(Properties config, @Nullable Deserializer<K> kd, @Nullable Deserializer<V> vd) {
            def replacement = next
            next = null
            return replacement ?: new MockConsumer<K, V>("earliest")
        }
    }
}
