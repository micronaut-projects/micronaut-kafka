package io.micronaut.configuration.kafka.processor.reload

import io.micronaut.configuration.kafka.ConsumerRegistrar
import io.micronaut.configuration.kafka.ConsumerRegistrar.RegistrationContext
import io.micronaut.configuration.kafka.ConsumerRegistry
import io.micronaut.configuration.kafka.KafkaConsumerFactory
import io.micronaut.configuration.kafka.ProducerRegistry
import io.micronaut.configuration.kafka.annotation.KafkaClient
import io.micronaut.configuration.kafka.annotation.KafkaListener
import io.micronaut.configuration.kafka.annotation.OffsetReset
import io.micronaut.configuration.kafka.annotation.OffsetStrategy
import io.micronaut.configuration.kafka.annotation.Topic
import io.micronaut.configuration.kafka.config.AbstractKafkaConsumerConfiguration
import io.micronaut.configuration.kafka.event.KafkaConsumerRegistrarReloadedEvent
import io.micronaut.configuration.kafka.serde.SerdeRegistry
import io.micronaut.context.ApplicationContext
import io.micronaut.context.DefaultBeanContext
import io.micronaut.context.annotation.Factory
import io.micronaut.context.annotation.Parameter
import io.micronaut.context.annotation.Prototype
import io.micronaut.context.annotation.Replaces
import io.micronaut.context.annotation.Requires
import io.micronaut.context.event.BeanPreDestroyEvent
import io.micronaut.context.event.BeanPreDestroyEventListener
import io.micronaut.context.reload.ClassChange
import io.micronaut.context.reload.ClassChangeEvent
import io.micronaut.context.reload.ReloadStrategy
import io.micronaut.core.annotation.Order
import io.micronaut.inject.BeanDefinition
import io.micronaut.inject.qualifiers.Qualifiers
import io.micronaut.runtime.event.annotation.EventListener
import io.micronaut.scheduling.TaskExecutors
import jakarta.annotation.PreDestroy
import jakarta.inject.Named
import jakarta.inject.Singleton
import org.apache.kafka.clients.consumer.Consumer
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.clients.consumer.ConsumerRecords
import org.apache.kafka.clients.consumer.MockConsumer
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.serialization.Serializer
import spock.lang.Specification
import spock.util.concurrent.PollingConditions

import java.time.Duration
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.CountDownLatch
import java.util.concurrent.ExecutorService
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

/**
 * The development reloader over consumers that are {@link MockConsumer}s: no broker is needed.
 */
class KafkaReloadSpec extends Specification {

    private static final String RELOADER = 'io.micronaut.configuration.kafka.processor.DevelopmentKafkaReloader'
    private static final String TOPIC = 'reload-spec-topic'
    private static final String METHOD_TOPIC = 'reload-spec-method-topic'
    private static final String AWARE_TOPIC = 'reload-spec-aware-topic'
    private static final String BATCH_TOPIC = 'reload-spec-batch-topic'

    PollingConditions conditions = new PollingConditions(timeout: 10)

    void setup() {
        MockConsumers.created.clear()
        MockConsumerFactory.contextLoaders.clear()
        MockConsumerFactory.failing = false
        ReloadListener.consumersOpenOnDestroy.clear()
        ReloadListener.handlingOnDestroy.clear()
        ReloadListener.hold = null
        ReloadListener.handling = false
        ReloadBatchListener.hold = null
        ReloadBatchListener.inFlight = false
        ReloadBatchListener.inFlightOnDestroy.clear()
    }

    void "runtime consumers can be rebuilt once after a #changed.simpleName change"() {
        given:
        ApplicationContext context = devContext(true, ['spec.runtime-consumer': true])
        def owner = context.getBean(RuntimeConsumerOwner)
        owner.register(context.getBean(ConsumerRegistrar))
        def first = owner.current
        conditions.eventually { assert first.polled }

        when:
        context.publishEvent(classChange([] as Set, [new ClassChange(changed.name, ClassChange.Kind.MODIFIED)], ReloadStrategy.RELOAD))

        then:
        closed(first)
        conditions.eventually { assert owner.reloads == [['runtime'] as Set] }
        !owner.current.is(first)
        context.getBean(ConsumerRegistry).getConsumer('runtime').is(owner.current)
        consume(owner.current, 'runtime-topic', 'after reload')
        conditions.eventually { assert owner.received == ['after reload'] }

        cleanup:
        context.close()

        where:
        changed << [ReloadListener, ReloadSerializer]
    }

    void "a registrar looked up before the old processor finishes destruction restores runtime IDs once"() {
        given:
        def pool = Executors.newFixedThreadPool(1)
        ApplicationContext context = ApplicationContext.builder()
            .properties(kafkaProperties() + ['micronaut.dev.enabled': true, 'spec.runtime-consumer': true, 'spec.pause-destruction': true])
            .beanDependencyTrackingEnabled(true)
            .build()
        context.registerSingleton(ExecutorService, pool, Qualifiers.byName(TaskExecutors.MESSAGE_CONSUMER), false)
        context.start()
        def pause = context.getBean(PauseRegistrarDestruction)
        def owner = context.getBean(RuntimeConsumerOwner)
        def original = context.getBean(ConsumerRegistrar)
        // Exactly one worker per annotated consumer plus the runtime consumer.
        pool.maximumPoolSize = original.consumerIds.size() + 1
        pool.corePoolSize = pool.maximumPoolSize
        owner.register(original)
        def first = owner.current
        conditions.eventually {
            assert first.polled
            assert pool.activeCount == pool.maximumPoolSize
        }
        def notified = new CountDownLatch(1)
        owner.onRegistration = { notified.countDown() }

        when:
        def recreation = CompletableFuture.runAsync { context.recreate(original) }
        assert pause.removed.await(5, TimeUnit.SECONDS)
        def replacement = context.getBean(ConsumerRegistrar)
        // Hold destruction beyond the registration timeout. No workers are available yet.
        assert !notified.await(1500, TimeUnit.MILLISECONDS)
        pause.resume.countDown()
        recreation.get(5, TimeUnit.SECONDS)

        then:
        !replacement.is(original)
        replacement.is(context.getBean(ConsumerRegistrar))
        closed(first)
        conditions.eventually {
            assert owner.reloads == [['runtime'] as Set]
            assert replacement.getConsumer('runtime').is(owner.current)
            assert owner.current.polled
        }

        cleanup:
        pause.resume.countDown()
        context.close()
        pool.shutdownNow()
    }

    void "a failing owner does not prevent another owner restoring or leave stale IDs for the next reload"() {
        given:
        ApplicationContext context = devContext(true, ['spec.runtime-consumer': true, 'spec.failing-owner': true])
        def owner = context.getBean(RuntimeConsumerOwner)
        def failing = context.getBean(FailingRuntimeOwner)
        def registrar = context.getBean(ConsumerRegistrar)
        registrar.register(new RegistrationContext<>('broken', new PollingMockConsumer<>(), 'broken-topic', OffsetStrategy.AUTO, {}))
        owner.register(registrar)

        when:
        context.recreate(registrar)

        then:
        conditions.eventually {
            assert failing.attempts == 1
            assert owner.reloads == [['broken', 'runtime'] as Set]
            assert context.getBean(ConsumerRegistry).getConsumer('runtime').is(owner.current)
        }
        consume(owner.current, 'runtime-topic', 'restored')
        conditions.eventually { assert owner.received == ['restored'] }

        when:
        context.recreate(context.getBean(ConsumerRegistrar))

        then:
        conditions.eventually {
            assert owner.reloads.size() == 2
            assert owner.reloads.last() == ['runtime'] as Set
            assert failing.attempts == 1
        }

        cleanup:
        context.close()
    }

    void "a new annotated listener skips a runtime ID pending restoration"() {
        given:
        ApplicationContext context = devContext(true, ['spec.runtime-consumer': true])
        def owner = context.getBean(RuntimeConsumerOwner)
        int next = context.getBean(ConsumerRegistry).consumerIds
            .findAll { it.startsWith('kafka-consumer-') }
            .collect { it.tokenize('-').last().toInteger() }
            .max() + 1
        owner.id = "kafka-consumer-${next}"
        owner.register(context.getBean(ConsumerRegistrar))
        def restoring = new CountDownLatch(1)
        def resume = new CountDownLatch(1)
        owner.onRegistration = { String step ->
            if (step == 'before') {
                restoring.countDown()
                assert resume.await(10, TimeUnit.SECONDS)
            }
        }

        when:
        context.recreate(context.getBean(ConsumerRegistry))
        assert restoring.await(5, TimeUnit.SECONDS)
        def replacement = context.getBean(ConsumerRegistry)
        def definition = context.getBeanDefinition(ReloadListener)
        replacement.process(definition, definition.getRequiredMethod('receive', String))
        resume.countDown()

        then:
        replacement.getConsumerSubscription("kafka-consumer-${next + 1}") == [TOPIC] as Set
        conditions.eventually {
            assert owner.reloads == [[owner.id] as Set]
            assert replacement.getConsumer(owner.id).is(owner.current)
        }

        cleanup:
        resume.countDown()
        context.close()
    }

    void "a second reload restores runtime consumers when the first owner pauses #phase registration"() {
        given:
        ApplicationContext context = devContext(true, ['spec.runtime-consumer': true])
        def owner = context.getBean(RuntimeConsumerOwner)
        owner.register(context.getBean(ConsumerRegistrar))
        def first = owner.current
        conditions.eventually { assert first.polled }
        def restoring = new CountDownLatch(1)
        def resume = new CountDownLatch(1)
        owner.onRegistration = { String step ->
            if (step != phase) {
                return
            }
            restoring.countDown()
            assert resume.await(10, TimeUnit.SECONDS)
        }

        when: 'a second reload replaces the registrar while the owner is handling its event'
        context.recreate(context.getBean(ConsumerRegistry))
        assert restoring.await(5, TimeUnit.SECONDS)
        def intermediate = context.getBean(ConsumerRegistry)
        context.recreate(intermediate)
        def latest = context.getBean(ConsumerRegistry)
        resume.countDown()

        then:
        closed(first)
        !latest.is(intermediate)
        conditions.eventually {
            assert owner.reloads.size() == completedRegistrations
            assert latest.getConsumer('runtime').is(owner.current)
        }
        consume(owner.current, 'runtime-topic', 'after overlapping reloads')
        conditions.eventually { assert owner.received == ['after overlapping reloads'] }

        cleanup:
        resume.countDown()
        context.close()

        where:
        phase    | completedRegistrations
        'before' | 1
        'after'  | 2
    }

    void "in development mode a non-blocking batch listener whose publisher has not terminated is recreated only once it has"() {
        given:
        ApplicationContext context = devContext(true)
        context.getBean(Class.forName(RELOADER)).consumersStopTimeout = Duration.ofMillis(200)
        ReloadBatchListener listener = context.getBean(ReloadBatchListener)
        conditions.eventually { assert MockConsumers.on(BATCH_TOPIC).findAll { !it.closed() && it.polled }.size() == 1 }
        MockConsumer<?, ?> batchFirst = MockConsumers.on(BATCH_TOPIC).find { !it.closed() }
        ReloadBatchListener.hold = new CountDownLatch(1)
        consume(batchFirst, BATCH_TOPIC, 'held')
        conditions.eventually { assert ReloadBatchListener.inFlight }

        when: 'the batch listener class is redefined in place while its publisher runs, the poll loop having returned'
        context.publishEvent(classChange([] as Set, [new ClassChange(ReloadBatchListener.name, ClassChange.Kind.MODIFIED)], ReloadStrategy.RELOAD))

        then: 'it is not destroyed under its publisher'
        context.getBean(ReloadBatchListener).is(listener)
        ReloadBatchListener.inFlightOnDestroy.isEmpty()

        when: 'the publisher terminates'
        ReloadBatchListener.hold.countDown()

        then: 'the listener is recreated, and destroyed after its publisher terminated'
        conditions.eventually { assert !context.getBean(ReloadBatchListener).is(listener) }
        !ReloadBatchListener.inFlightOnDestroy.isEmpty()
        !ReloadBatchListener.inFlightOnDestroy.contains(true)
        closed(batchFirst)

        cleanup:
        ReloadBatchListener.hold?.countDown()
        context.close()
    }

    void "in development mode a listener still handling a record when the wait for the consumers ends is recreated only once it has handled it"() {
        given:
        ApplicationContext context = devContext(true)
        // the wait for the consumers to stop, 30 seconds otherwise, ends while the listener handles the record
        context.getBean(Class.forName(RELOADER)).consumersStopTimeout = Duration.ofMillis(200)
        ReloadListener listener = context.getBean(ReloadListener)
        ConsumerRegistry registry = context.getBean(ConsumerRegistry)
        MockConsumer<?, ?> first = polling()
        ReloadListener.hold = new CountDownLatch(1)
        consume(first, 'slow')
        conditions.eventually { assert ReloadListener.handling }

        when: 'the listener class is redefined in place while it handles the record'
        context.publishEvent(classChange([] as Set, [new ClassChange(ReloadListener.name, ClassChange.Kind.MODIFIED)], ReloadStrategy.RELOAD))

        then: 'it is not destroyed under the record it handles'
        context.getBean(ReloadListener).is(listener)
        context.getBean(ConsumerRegistry).is(registry)
        ReloadListener.handlingOnDestroy.isEmpty()

        when: 'another listener class is redefined in place while the restart waits'
        ReloadMethodListener methodListener = context.getBean(ReloadMethodListener)
        int consumers = MockConsumers.mine().size()
        context.publishEvent(classChange([] as Set, [new ClassChange(ReloadMethodListener.name, ClassChange.Kind.MODIFIED)], ReloadStrategy.RELOAD))

        then: 'it waits with the first'
        context.getBean(ReloadMethodListener).is(methodListener)

        when: 'it has handled the record'
        ReloadListener.hold.countDown()

        then: 'the consumers are restarted on a new listener, which was destroyed after the record was handled and its consumer closed'
        conditions.eventually {
            assert !context.getBean(ReloadListener).is(listener)
            assert !context.getBean(ConsumerRegistry).is(registry)
        }
        closed(first)
        ReloadListener.handlingOnDestroy == [false]
        ReloadListener.consumersOpenOnDestroy == [false]
        listener.received == ['slow']
        MockConsumer<?, ?> second = polling()
        !second.is(first)

        and: 'both changes are made in one restart'
        !context.getBean(ReloadMethodListener).is(methodListener)
        restarts(consumers) == 1

        cleanup:
        ReloadListener.hold?.countDown()
        context.close()
    }

    void "in development mode an in-place change of a listener class restarts the consumers on a new processor and a new listener, and a restart or an unrelated change does not"() {
        given:
        ApplicationContext context = devContext(true)
        ReloadListener listener = context.getBean(ReloadListener)
        ConsumerRegistry registry = context.getBean(ConsumerRegistry)
        MockConsumer<?, ?> first = polling()

        expect: 'the reloader exists only in development mode'
        context.containsBean(reloader())
        first.subscription() == [TOPIC] as Set
        consume(first, 'one')
        conditions.eventually { assert listener.received == ['one'] }

        when: 'the application restarts: the new context starts its own consumers'
        context.publishEvent(classChange([ReloadListener.classLoader] as Set, [], ReloadStrategy.RESTART))

        then:
        !first.closed()
        context.getBean(ConsumerRegistry).is(registry)
        MockConsumers.mine().size() == 1

        when: 'a class that is not a listener is redefined in place'
        context.publishEvent(classChange([] as Set, [new ClassChange(KafkaReloadSpec.name, ClassChange.Kind.MODIFIED)], ReloadStrategy.RELOAD))

        then:
        !first.closed()
        context.getBean(ConsumerRegistry).is(registry)
        context.getBean(ReloadListener).is(listener)

        when: 'the listener class is redefined in place'
        int consumers = MockConsumers.mine().size()
        context.publishEvent(classChange([] as Set, [new ClassChange(ReloadListener.name, ClassChange.Kind.MODIFIED)], ReloadStrategy.RELOAD))
        ReloadListener recreated = context.getBean(ReloadListener)

        then: 'the consumer of the replaced code is closed, and it left the group as it closed'
        closed(first)

        and: 'it was closed before the listener it delivered records to was destroyed'
        ReloadListener.consumersOpenOnDestroy == [false]

        and: 'the processor and the listener are new, and a new consumer subscribes for the new listener'
        !context.getBean(ConsumerRegistry).is(registry)
        !recreated.is(listener)
        !context.getBean(ConsumerRegistry).consumerIds.isEmpty()
        MockConsumer<?, ?> second = polling()
        !second.is(first)
        second.subscription() == [TOPIC] as Set
        restarts(consumers) == 1

        and: 'records reach the new listener only'
        consume(second, 'two')
        conditions.eventually { assert recreated.received == ['two'] }
        listener.received == ['one']

        cleanup:
        context.close()
    }

    void "in development mode the consumers are restarted with the classloader of the context as the context classloader, and a restart that fails is logged as an error"() {
        given:
        ApplicationContext context = devContext(true)
        MockConsumer<?, ?> first = polling()
        Thread thread = Thread.currentThread()
        ClassLoader previous = thread.contextClassLoader
        // the thread that applies a reload has the classloader of the runtime, not the application's
        ClassLoader runtimeLoader = new URLClassLoader(new URL[0], (ClassLoader) null)
        def errors = Class.forName('ch.qos.logback.core.read.ListAppender').getDeclaredConstructor().newInstance()
        errors.start()
        def logger = org.slf4j.LoggerFactory.getLogger(RELOADER)
        logger.addAppender(errors)

        when: 'the listener class is redefined in place'
        thread.contextClassLoader = runtimeLoader
        MockConsumerFactory.contextLoaders.clear()
        context.publishEvent(classChange([] as Set, [new ClassChange(ReloadListener.name, ClassChange.Kind.MODIFIED)], ReloadStrategy.RELOAD))

        then: 'the new consumers were built with the classloader of the context, and the thread has its own back'
        closed(first)
        !MockConsumerFactory.contextLoaders.isEmpty()
        MockConsumerFactory.contextLoaders.every { it.is(context.classLoader) }
        thread.contextClassLoader.is(runtimeLoader)
        MockConsumer<?, ?> second = polling()

        when: 'a consumer cannot be built as the consumers restart'
        MockConsumerFactory.failing = true
        context.publishEvent(classChange([] as Set, [new ClassChange(ReloadListener.name, ClassChange.Kind.MODIFIED)], ReloadStrategy.RELOAD))

        then: 'the failure is logged as an error, and the thread has its own classloader back'
        noExceptionThrown()
        closed(second)
        errors.list.any { it.level.toString() == 'ERROR' && it.formattedMessage.startsWith('The Kafka consumers could not be restarted') }
        thread.contextClassLoader.is(runtimeLoader)

        cleanup:
        logger.detachAppender(errors)
        MockConsumerFactory.failing = false
        thread.contextClassLoader = previous
        context.close()
    }

    void "in development mode a serde change or a retired classloader recreates the serde and producer registries, the Kafka clients, and restarts the consumers"() {
        given:
        ApplicationContext context = devContext(true)
        ReloadClient client = context.getBean(ReloadClient)
        SerdeRegistry serdes = context.getBean(SerdeRegistry)
        ProducerRegistry producers = context.getBean(ProducerRegistry)
        ConsumerRegistry registry = context.getBean(ConsumerRegistry)
        ReloadListener listener = context.getBean(ReloadListener)
        MockConsumer<?, ?> first = polling()

        when: 'a serde is redefined in place'
        int consumers = MockConsumers.mine().size()
        context.publishEvent(classChange([] as Set, [new ClassChange(ReloadSerializer.name, ClassChange.Kind.MODIFIED)], ReloadStrategy.RELOAD))

        then: 'the registries keyed by class are new, and so are the beans that received them'
        !context.getBean(SerdeRegistry).is(serdes)
        !context.getBean(ProducerRegistry).is(producers)
        !context.getBean(ReloadClient).is(client)
        !context.getBean(ConsumerRegistry).is(registry)

        and: 'the consumers are started again, the listener bean being unchanged'
        closed(first)
        MockConsumer<?, ?> second = polling()
        !second.is(first)
        context.getBean(ReloadListener).is(listener)

        and: 'they are started once: the composite registry received the others, and goes with the first of them'
        restarts(consumers) == 1

        when: 'a reload retires a classloader'
        consumers = MockConsumers.mine().size()
        serdes = context.getBean(SerdeRegistry)
        registry = context.getBean(ConsumerRegistry)
        context.publishEvent(classChange([ReloadListener.classLoader] as Set, [], ReloadStrategy.RELOAD))

        then:
        closed(second)
        !context.getBean(SerdeRegistry).is(serdes)
        !context.getBean(ConsumerRegistry).is(registry)
        MockConsumer<?, ?> third = polling()
        !third.is(second)
        restarts(consumers) == 1

        cleanup:
        context.close()
    }

    void "in development mode a serde definition registered or removed while running recreates the serde and producer registries"() {
        given:
        ApplicationContext context = devContext(true)
        SerdeRegistry serdes = context.getBean(SerdeRegistry)
        ProducerRegistry producers = context.getBean(ProducerRegistry)
        ReloadClient client = context.getBean(ReloadClient)
        MockConsumer<?, ?> first = polling()
        BeanDefinition<?> serializer = context.getBeanDefinition(Serializer, Qualifiers.byName('reload-spec'))

        when: 'the launcher registers a serializer definition'
        int consumers = MockConsumers.mine().size()
        ((DefaultBeanContext) context).notifyDefinitionChange([], [serializer])

        then: 'the registries keyed by class are new, and so are the beans that received them'
        !context.getBean(SerdeRegistry).is(serdes)
        !context.getBean(ProducerRegistry).is(producers)
        !context.getBean(ReloadClient).is(client)
        closed(first)
        MockConsumer<?, ?> second = polling()
        restarts(consumers) == 1

        when: 'the launcher removes it'
        consumers = MockConsumers.mine().size()
        serdes = context.getBean(SerdeRegistry)
        producers = context.getBean(ProducerRegistry)
        ((DefaultBeanContext) context).notifyDefinitionChange([serializer], [])

        then:
        !context.getBean(SerdeRegistry).is(serdes)
        !context.getBean(ProducerRegistry).is(producers)
        closed(second)
        polling() != second
        restarts(consumers) == 1

        cleanup:
        context.close()
    }

    void "in development mode a definition of a bean that is both a serializer and a deserializer, registered or removed, restarts the consumers once"() {
        given:
        ApplicationContext context = devContext(true)
        MockConsumer<?, ?> first = polling()
        BeanDefinition<?> both = context.getBeanDefinition(ReloadBothSerde)

        when: 'the launcher registers it'
        int consumers = MockConsumers.mine().size()
        ((DefaultBeanContext) context).notifyDefinitionChange([], [both])

        then: 'one restart, not one per serde type the bean is'
        closed(first)
        MockConsumer<?, ?> second = polling()
        restarts(consumers) == 1

        when: 'the launcher removes it'
        consumers = MockConsumers.mine().size()
        ((DefaultBeanContext) context).notifyDefinitionChange([both], [])

        then:
        closed(second)
        polling() != second
        restarts(consumers) == 1

        cleanup:
        context.close()
    }

    void "in development mode an in-place change of a factory that produces a serde recreates the serde and producer registries, and of a factory of other beans does not"() {
        given:
        ApplicationContext context = devContext(true)
        SerdeRegistry serdes = context.getBean(SerdeRegistry)
        ProducerRegistry producers = context.getBean(ProducerRegistry)
        MockConsumer<?, ?> first = polling()

        when: 'a factory of consumers is redefined in place'
        context.publishEvent(classChange([] as Set, [new ClassChange(MockConsumerFactory.name, ClassChange.Kind.MODIFIED)], ReloadStrategy.RELOAD))

        then:
        context.getBean(SerdeRegistry).is(serdes)
        context.getBean(ProducerRegistry).is(producers)
        !first.closed()

        when: 'the factory of a serializer is redefined in place'
        int consumers = MockConsumers.mine().size()
        context.publishEvent(classChange([] as Set, [new ClassChange(ReloadSerdeFactory.name, ClassChange.Kind.MODIFIED)], ReloadStrategy.RELOAD))

        then:
        !context.getBean(SerdeRegistry).is(serdes)
        !context.getBean(ProducerRegistry).is(producers)
        closed(first)
        polling() != first
        restarts(consumers) == 1

        cleanup:
        context.close()
    }

    void "in development mode an in-place change of a factory that produces a serde recreates the serde before the registry that received it"() {
        given:
        ReloadSerdeProductFactory.prefix = 'first'
        ApplicationContext context = devContext(true, ['spec.serde-product': true])
        ReloadProductSerdeRegistry registry = context.getBean(ReloadProductSerdeRegistry)

        expect:
        new String(registry.getSerde(ReloadValue).serializer().serialize(TOPIC, new ReloadValue('x'))) == 'first:x'

        when: 'the factory is redefined in place, and builds its serde differently'
        ReloadSerdeProductFactory.prefix = 'second'
        context.publishEvent(classChange([] as Set, [new ClassChange(ReloadSerdeProductFactory.name, ClassChange.Kind.MODIFIED)], ReloadStrategy.RELOAD))
        ReloadProductSerdeRegistry recreated = context.getBean(ReloadProductSerdeRegistry)

        then: 'the registry that received the serde is new, and holds the serde the changed factory built'
        !recreated.is(registry)
        new String(recreated.getSerde(ReloadValue).serializer().serialize(TOPIC, new ReloadValue('x'))) == 'second:x'

        cleanup:
        context.close()
    }

    void "in development mode an in-place change of a Kafka client restarts the consumers once"() {
        given:
        ApplicationContext context = devContext(true)
        MockConsumer<?, ?> first = polling()
        int consumers = MockConsumers.mine().size()

        when:
        context.publishEvent(classChange([] as Set, [new ClassChange(ReloadClient.name, ClassChange.Kind.MODIFIED)], ReloadStrategy.RELOAD))

        then:
        closed(first)
        polling() != first
        restarts(consumers) == 1

        cleanup:
        context.close()
    }

    void "in development mode one in-place change of a listener and a serde restarts the consumers once, on a new listener"() {
        given:
        ApplicationContext context = devContext(true)
        ReloadListener listener = context.getBean(ReloadListener)
        SerdeRegistry serdes = context.getBean(SerdeRegistry)
        MockConsumer<?, ?> first = polling()
        int consumers = MockConsumers.mine().size()

        when:
        context.publishEvent(classChange([] as Set, [new ClassChange(ReloadListener.name, ClassChange.Kind.MODIFIED), new ClassChange(ReloadSerializer.name, ClassChange.Kind.MODIFIED)], ReloadStrategy.RELOAD))
        ReloadListener recreated = context.getBean(ReloadListener)

        then:
        closed(first)
        MockConsumer<?, ?> second = polling()
        restarts(consumers) == 1
        !recreated.is(listener)
        !context.getBean(SerdeRegistry).is(serdes)

        and: 'records reach the new listener only'
        consume(second, 'one')
        conditions.eventually { assert recreated.received == ['one'] }
        listener.received.isEmpty()

        cleanup:
        context.close()
    }

    void "in development mode a serde change recreates every serde registry, each one the composite received restarting the consumers"() {
        given:
        ApplicationContext context = devContext(true, ['spec.custom-registry': true])
        ReloadSerdeRegistry custom = context.getBean(ReloadSerdeRegistry)
        SerdeRegistry serdes = context.getBean(SerdeRegistry)
        MockConsumer<?, ?> first = polling()
        int consumers = MockConsumers.mine().size()

        when:
        context.publishEvent(classChange([] as Set, [new ClassChange(ReloadSerializer.name, ClassChange.Kind.MODIFIED)], ReloadStrategy.RELOAD))

        then:
        closed(first)
        polling() != first
        !context.getBean(ReloadSerdeRegistry).is(custom)
        !context.getBean(SerdeRegistry).is(serdes)

        and: 'one restart for the JSON registry and one for this one, as the context recreates one bean at a time'
        restarts(consumers) == 2

        cleanup:
        context.close()
    }

    void "in development mode a listener definition registered while running restarts the consumers once"() {
        given:
        ApplicationContext context = devContext(true)
        MockConsumer<?, ?> first = polling()
        BeanDefinition<?> definition = context.getBeanDefinition(ReloadListener)

        when: 'the launcher swaps the definition of the listener for another of the same class'
        int consumers = MockConsumers.on(METHOD_TOPIC).size()
        ((DefaultBeanContext) context).notifyDefinitionChange([definition], [definition])

        then: 'every consumer started before is closed, and exactly one consumer polls for the listener'
        conditions.eventually {
            assert MockConsumers.mine().findAll { !it.closed() }.size() == 1
        }
        closed(first)
        !context.getBean(ConsumerRegistry).consumerIds.isEmpty()

        and: 'another listener counts the restarts: the context also gives the running processor the methods of an added definition'
        MockConsumers.on(METHOD_TOPIC).size() - consumers == 1

        cleanup:
        context.close()
    }

    void "in development mode a definition of a bean whose listener is on a method, registered while running, restarts the consumers once"() {
        given:
        ApplicationContext context = devContext(true)
        MockConsumer<?, ?> first = polling()
        conditions.eventually { assert MockConsumers.on(METHOD_TOPIC).findAll { !it.closed() }.size() == 1 }
        MockConsumer<?, ?> methodFirst = MockConsumers.on(METHOD_TOPIC).find { !it.closed() }
        BeanDefinition<?> definition = context.getBeanDefinition(ReloadMethodListener)

        expect: 'the class carries no listener stereotype, only its method does'
        !definition.hasStereotype(KafkaListener)

        when: 'the launcher swaps the definition of the method-scoped listener for another of the same class'
        int consumers = MockConsumers.mine().size()
        ((DefaultBeanContext) context).notifyDefinitionChange([definition], [definition])

        then: 'every consumer started before is closed, and exactly one consumer polls for each listener'
        closed(first)
        closed(methodFirst)
        polling() != first
        conditions.eventually { assert MockConsumers.on(METHOD_TOPIC).findAll { !it.closed() }.size() == 1 }
        restarts(consumers) == 1

        cleanup:
        context.close()
    }

    void "in development mode a definition of a listener of a generic interface, registered or removed while running, restarts the consumers"() {
        given:
        ApplicationContext context = devContext(true)
        MockConsumer<?, ?> first = polling()
        conditions.eventually { assert MockConsumers.on(AWARE_TOPIC).findAll { !it.closed() }.size() == 1 }
        MockConsumer<?, ?> awareFirst = MockConsumers.on(AWARE_TOPIC).find { !it.closed() }
        BeanDefinition<?> definition = context.getBeanDefinition(ReloadAwareListener)

        when: 'the launcher removes the definition of a listener that implements ConsumerAware<K, V>'
        ((DefaultBeanContext) context).notifyDefinitionChange([definition], [])

        then: 'the consumers are restarted: the notice alone leaves the definition registered, so the new processor starts one again'
        closed(first)
        closed(awareFirst)
        MockConsumer<?, ?> second = polling()
        conditions.eventually { assert MockConsumers.on(AWARE_TOPIC).findAll { !it.closed() }.size() == 1 }
        MockConsumer<?, ?> awareSecond = MockConsumers.on(AWARE_TOPIC).find { !it.closed() }

        when: 'the launcher registers it again'
        ((DefaultBeanContext) context).notifyDefinitionChange([], [definition])

        then: 'the consumers are restarted, and one polls for it again'
        closed(second)
        closed(awareSecond)
        polling() != second
        conditions.eventually { assert MockConsumers.on(AWARE_TOPIC).findAll { !it.closed() }.size() == 1 }

        cleanup:
        context.close()
    }

    void "in development mode the context starts the consumers again on a new processor when another module recreates a bean the processor received, without the reloader"() {
        given:
        ApplicationContext context = devContext(true, ['spec.runtime-consumer': true])
        ConsumerRegistry registry = context.getBean(ConsumerRegistry)
        ReloadListener listener = context.getBean(ReloadListener)
        MockConsumer<?, ?> first = polling()
        def owner = context.getBean(RuntimeConsumerOwner)
        owner.register(context.getBean(ConsumerRegistrar))
        def firstRuntime = owner.current
        conditions.eventually { assert firstRuntime.polled }

        when: 'a module recreates the serde registry for a change of its own, which destroys the processor'
        context.recreate(context.getBean(SerdeRegistry))

        then: 'the context created the processor again at once, and gave it the listener methods: no class change follows'
        closed(first)
        !context.getBean(ConsumerRegistry).is(registry)
        MockConsumer<?, ?> second = polling()
        !second.is(first)
        second.subscription() == [TOPIC] as Set

        and: 'records reach the listener, which was not recreated'
        consume(second, 'two')
        conditions.eventually { assert listener.received == ['two'] }

        and: 'the runtime consumer owner receives one event and resumes delivery'
        closed(firstRuntime)
        conditions.eventually { assert owner.reloads == [['runtime'] as Set] }
        def secondRuntime = owner.current
        context.getBean(ConsumerRegistry).getConsumer('runtime').is(secondRuntime)
        consume(secondRuntime, 'runtime-topic', 'after serde recreation')
        conditions.eventually { assert owner.received == ['after serde recreation'] }

        when: 'the processor itself is recreated'
        context.recreate(context.getBean(ConsumerRegistry))

        then: 'exactly one consumer polls on the new processor'
        closed(second)
        polling() != second
        closed(secondRuntime)
        conditions.eventually { assert owner.reloads == [['runtime'] as Set, ['runtime'] as Set] }
        context.getBean(ConsumerRegistry).getConsumer('runtime').is(owner.current)
        consume(owner.current, 'runtime-topic', 'after processor recreation')
        conditions.eventually { assert owner.received == ['after serde recreation', 'after processor recreation'] }

        cleanup:
        context.close()
    }

    void "in development mode a context that does not track bean dependencies keeps the consumers running"() {
        given:
        ApplicationContext context = devContext(false)
        ConsumerRegistry registry = context.getBean(ConsumerRegistry)
        MockConsumer<?, ?> first = polling()

        expect:
        context.containsBean(reloader())

        when:
        context.publishEvent(classChange([] as Set, [new ClassChange(ReloadListener.name, ClassChange.Kind.MODIFIED)], ReloadStrategy.RELOAD))

        then:
        !first.closed()
        context.getBean(ConsumerRegistry).is(registry)
        MockConsumers.mine().size() == 1

        cleanup:
        context.close()
    }

    void "outside development mode there is no reloader, and the same beans keep their consumers through class changes"() {
        given:
        ApplicationContext context = ApplicationContext.run(kafkaProperties())
        ConsumerRegistry registry = context.getBean(ConsumerRegistry)
        SerdeRegistry serdes = context.getBean(SerdeRegistry)
        ReloadListener listener = context.getBean(ReloadListener)
        MockConsumer<?, ?> first = polling()

        expect:
        !context.containsBean(reloader())

        when:
        context.publishEvent(classChange([ReloadListener.classLoader] as Set, [new ClassChange(ReloadListener.name, ClassChange.Kind.MODIFIED)], ReloadStrategy.RELOAD))

        then:
        !first.closed()
        context.getBean(ConsumerRegistry).is(registry)
        context.getBean(SerdeRegistry).is(serdes)
        context.getBean(ReloadListener).is(listener)
        MockConsumers.mine().size() == 1

        and: 'the listener consumes as before'
        consume(first, 'one')
        conditions.eventually { assert listener.received == ['one'] }

        cleanup:
        context.close()
    }

    // the processor creates and subscribes its consumers as the context creates it, before the change returns, so
    // the consumers created since count the restarts, whichever of them were closed again at once
    private static int restarts(int consumersBefore) {
        return MockConsumers.mine().size() - consumersBefore
    }

    // a consumer closes as its poll loop ends, which a consumer that never polled may reach after the processor is destroyed
    private boolean closed(MockConsumer<?, ?> consumer) {
        conditions.eventually { assert consumer.closed() }
        return true
    }

    private PollingMockConsumer<?, ?> polling() {
        conditions.eventually {
            List<PollingMockConsumer> open = MockConsumers.mine().findAll { !it.closed() }
            assert open.size() == 1
            assert open[0].polled
        }
        return MockConsumers.mine().find { !it.closed() }
    }

    private static boolean consume(MockConsumer<?, ?> consumer, String value) {
        return consume(consumer, TOPIC, value)
    }

    private static boolean consume(MockConsumer<?, ?> consumer, String topic, String value) {
        TopicPartition partition = new TopicPartition(topic, 0)
        consumer.schedulePollTask {
            consumer.rebalance([partition])
            consumer.updateBeginningOffsets([(partition): 0L])
            consumer.addRecord(new ConsumerRecord(topic, 0, 0L, null, value))
        }
        return true
    }

    private static ApplicationContext devContext(boolean track, Map<String, Object> properties = [:]) {
        return ApplicationContext.builder()
            .properties(kafkaProperties() + properties + ['micronaut.dev.enabled': true])
            .beanDependencyTrackingEnabled(track)
            .start()
    }

    private static Map<String, Object> kafkaProperties() {
        return ['spec.name': 'KafkaReloadSpec', 'kafka.bootstrap.servers': 'localhost:9', 'kafka.health.enabled': false]
    }

    private static Class<?> reloader() {
        return Class.forName(RELOADER)
    }

    private static ClassChangeEvent classChange(Set<ClassLoader> retired, List<ClassChange> changes, ReloadStrategy strategy) {
        return new ClassChangeEvent(KafkaReloadSpec, retired, KafkaReloadSpec.classLoader, changes, strategy)
    }
}

@Singleton
@Requires(property = 'spec.name', value = 'KafkaReloadSpec')
@Requires(property = 'spec.pause-destruction')
@Order(-100)
class PauseRegistrarDestruction implements BeanPreDestroyEventListener<ConsumerRegistrar> {
    final CountDownLatch removed = new CountDownLatch(1)
    final CountDownLatch resume = new CountDownLatch(1)

    @Override
    ConsumerRegistrar onPreDestroy(BeanPreDestroyEvent<ConsumerRegistrar> event) {
        removed.countDown()
        assert resume.await(10, TimeUnit.SECONDS)
        event.bean
    }
}

@Singleton
@Requires(property = 'spec.name', value = 'KafkaReloadSpec')
@Requires(property = 'spec.failing-owner')
class FailingRuntimeOwner {
    volatile int attempts

    @Order(-100)
    @EventListener
    void onReload(KafkaConsumerRegistrarReloadedEvent event) {
        if (event.consumerIds.contains('broken')) {
            attempts++
            throw new IllegalStateException('Cannot rebuild consumer')
        }
    }
}

@Singleton
@Requires(property = 'spec.name', value = 'KafkaReloadSpec')
@Requires(property = 'spec.runtime-consumer')
class RuntimeConsumerOwner {
    String id = 'runtime'
    final List<Set<String>> reloads = new CopyOnWriteArrayList<>()
    final List<String> received = new CopyOnWriteArrayList<>()
    PollingMockConsumer<String, String> current
    Closure onRegistration

    void register(ConsumerRegistrar registrar) {
        def consumer = new PollingMockConsumer<String, String>()
        try {
            onRegistration?.call('before')
            registrar.register(new RegistrationContext<>(id, consumer, 'runtime-topic', OffsetStrategy.AUTO, { received.add(it.value()) }))
            current = consumer
        } catch (Exception e) {
            consumer.close()
            throw e
        }
        onRegistration?.call('after')
    }

    @EventListener
    void onReload(KafkaConsumerRegistrarReloadedEvent event) {
        if (event.consumerIds.contains(id)) {
            register(event.source)
        }
        reloads.add(event.consumerIds)
    }
}

class MockConsumers {
    static final List<PollingMockConsumer> created = new CopyOnWriteArrayList<>()

    // the consumers of the listener of the spec: the other listeners of the test sources are started too
    static List<PollingMockConsumer> mine() {
        return on('reload-spec-topic')
    }

    static List<PollingMockConsumer> on(String topic) {
        return created.findAll { it.topics.contains(topic) }
    }
}

class PollingMockConsumer<K, V> extends MockConsumer<K, V> {
    volatile boolean polled
    final Set<String> topics = java.util.concurrent.ConcurrentHashMap.newKeySet()

    PollingMockConsumer() {
        super('earliest')
    }

    @Override
    synchronized void subscribe(Collection<String> subscribed) {
        topics.addAll(subscribed)
        super.subscribe(subscribed)
    }

    @Override
    synchronized ConsumerRecords<K, V> poll(Duration timeout) {
        polled = true
        // a broker would block for the timeout: the waiting gives the lock up, so the test can schedule records
        wait(20)
        return super.poll(timeout)
    }
}

@Factory
@Requires(property = 'spec.name', value = 'KafkaReloadSpec')
class MockConsumerFactory {
    // the context classloader of the thread each consumer was built on, through which Kafka loads the classes its configuration names
    static final List<ClassLoader> contextLoaders = new CopyOnWriteArrayList<>()
    static volatile boolean failing

    @Prototype
    @Replaces(factory = KafkaConsumerFactory, value = Consumer)
    <K, V> Consumer<K, V> createConsumer(@Parameter AbstractKafkaConsumerConfiguration<K, V> configuration) {
        contextLoaders.add(Thread.currentThread().contextClassLoader)
        if (failing) {
            throw new IllegalStateException('Cannot build the consumer')
        }
        PollingMockConsumer<K, V> consumer = new PollingMockConsumer<>()
        MockConsumers.created.add(consumer)
        return consumer
    }
}

@KafkaListener(offsetReset = OffsetReset.EARLIEST, groupId = 'reload-spec')
@Requires(property = 'spec.name', value = 'KafkaReloadSpec')
class ReloadListener {
    // for each destroyed listener, whether a consumer of its topic was still open as it was destroyed
    static final List<Boolean> consumersOpenOnDestroy = new CopyOnWriteArrayList<>()

    // for each destroyed listener, whether a listener was handling a record as it was destroyed
    static final List<Boolean> handlingOnDestroy = new CopyOnWriteArrayList<>()
    // what a record named slow waits for before it is handled
    static volatile CountDownLatch hold
    static volatile boolean handling

    final List<String> received = new CopyOnWriteArrayList<>()

    @Topic('reload-spec-topic')
    void receive(String value) {
        handling = true
        try {
            if (value == 'slow' && hold != null) {
                hold.await()
            }
            received.add(value)
        } finally {
            handling = false
        }
    }

    @PreDestroy
    void destroy() {
        handlingOnDestroy.add(handling)
        consumersOpenOnDestroy.add(MockConsumers.mine().any { !it.closed() })
    }
}

@KafkaListener(offsetReset = OffsetReset.EARLIEST, groupId = 'reload-spec-batch', batch = true)
@Requires(property = 'spec.name', value = 'KafkaReloadSpec')
class ReloadBatchListener {
    // for each destroyed listener, whether its publisher was still running as it was destroyed
    static final List<Boolean> inFlightOnDestroy = new CopyOnWriteArrayList<>()
    // what the publisher of a batch waits for before it terminates
    static volatile CountDownLatch hold
    static volatile boolean inFlight

    // a publisher that the poll loop subscribes to and does not wait for
    @Topic('reload-spec-batch-topic')
    reactor.core.publisher.Mono<Void> receive(List<String> values) {
        CountDownLatch latch = hold
        return reactor.core.publisher.Mono.<Void>fromRunnable {
            inFlight = true
            try {
                latch?.await()
            } finally {
                // before the completion is forwarded: a doFinally would run after the processor saw it
                inFlight = false
            }
        }.subscribeOn(reactor.core.scheduler.Schedulers.boundedElastic())
    }

    @PreDestroy
    void destroy() {
        inFlightOnDestroy.add(inFlight)
    }
}

@KafkaClient
@Requires(property = 'spec.name', value = 'KafkaReloadSpec')
interface ReloadClient {
    @Topic('reload-spec-topic')
    void send(String value)
}

class ReloadSerializer implements org.apache.kafka.common.serialization.Serializer<String> {
    @Override
    byte[] serialize(String topic, String data) {
        return data?.bytes
    }
}

@Singleton
@Requires(property = 'spec.name', value = 'KafkaReloadSpec')
@Requires(property = 'spec.custom-registry')
class ReloadSerdeRegistry implements SerdeRegistry {
    @Override
    <T> org.apache.kafka.common.serialization.Serde<T> getSerde(Class<T> type) {
        return null
    }
}

@Factory
@Requires(property = 'spec.name', value = 'KafkaReloadSpec')
class ReloadSerdeFactory {
    @Singleton
    @Named('reload-spec')
    Serializer<String> serializer() {
        return new ReloadSerializer()
    }
}

@Singleton
@Requires(property = 'spec.name', value = 'KafkaReloadSpec')
class ReloadMethodListener {
    @KafkaListener(offsetReset = OffsetReset.EARLIEST, groupId = 'reload-spec-method')
    @Topic('reload-spec-method-topic')
    void receive(String value) {
    }
}

@Singleton
@Named('reload-spec-both')
@Requires(property = 'spec.name', value = 'KafkaReloadSpec')
class ReloadBothSerde implements Serializer<String>, org.apache.kafka.common.serialization.Deserializer<String> {
    @Override
    byte[] serialize(String topic, String data) {
        return data?.bytes
    }

    @Override
    String deserialize(String topic, byte[] data) {
        return data == null ? null : new String(data)
    }

    @Override
    void configure(Map<String, ?> configs, boolean isKey) {
    }

    @Override
    void close() {
    }
}

@KafkaListener(offsetReset = OffsetReset.EARLIEST, groupId = 'reload-spec-aware')
@Requires(property = 'spec.name', value = 'KafkaReloadSpec')
class ReloadAwareListener implements io.micronaut.configuration.kafka.ConsumerAware<String, String> {
    @Override
    void setKafkaConsumer(Consumer<String, String> consumer) {
    }

    @Topic('reload-spec-aware-topic')
    void receive(String value) {
    }
}


class ReloadValue {
    final String value

    ReloadValue(String value) {
        this.value = value
    }
}

@Factory
@Requires(property = 'spec.name', value = 'KafkaReloadSpec')
@Requires(property = 'spec.serde-product')
class ReloadSerdeProductFactory {
    // what the factory method builds its serde from: a change of it stands for an edit of the method's code
    static volatile String prefix = 'first'

    @Singleton
    org.apache.kafka.common.serialization.Serde<ReloadValue> serde() {
        String built = prefix
        Serializer<ReloadValue> serializer = { String topic, ReloadValue data -> (built + ':' + data.value).bytes } as Serializer<ReloadValue>
        org.apache.kafka.common.serialization.Deserializer<ReloadValue> deserializer = { String topic, byte[] data -> new ReloadValue(new String(data)) } as org.apache.kafka.common.serialization.Deserializer<ReloadValue>
        return org.apache.kafka.common.serialization.Serdes.serdeFrom(serializer, deserializer)
    }
}

@Singleton
@Requires(property = 'spec.name', value = 'KafkaReloadSpec')
@Requires(property = 'spec.serde-product')
class ReloadProductSerdeRegistry implements SerdeRegistry {
    private final org.apache.kafka.common.serialization.Serde<ReloadValue> serde

    ReloadProductSerdeRegistry(org.apache.kafka.common.serialization.Serde<ReloadValue> serde) {
        this.serde = serde
    }

    @Override
    <T> org.apache.kafka.common.serialization.Serde<T> getSerde(Class<T> type) {
        return type == ReloadValue ? (org.apache.kafka.common.serialization.Serde<T>) serde : null
    }
}
