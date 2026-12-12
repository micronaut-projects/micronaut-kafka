package io.micronaut.configuration.kafka.streams.reload

import io.micronaut.configuration.kafka.streams.ConfiguredStreamBuilder
import io.micronaut.context.ApplicationContext
import io.micronaut.context.annotation.Factory
import io.micronaut.context.annotation.Requires
import io.micronaut.context.reload.ClassChange
import io.micronaut.context.reload.ClassChangeEvent
import io.micronaut.context.reload.ReloadStrategy
import io.micronaut.inject.qualifiers.Qualifiers
import jakarta.inject.Named
import jakarta.inject.Singleton
import org.apache.kafka.common.serialization.Serdes
import org.apache.kafka.streams.KafkaStreams
import org.apache.kafka.streams.StreamsConfig
import org.apache.kafka.streams.kstream.KStream
import spock.lang.Specification
import spock.lang.TempDir

import java.nio.file.Path
import java.util.concurrent.CopyOnWriteArrayList

/**
 * The streams reloader exists in development mode only. The rebuild of streams that are built but not started needs
 * no broker; the rebuild of running streams is covered by the KafkaStreamsReloadTest of test-suite-dev-reload.
 */
class KafkaStreamsReloaderSpec extends Specification {

    private static final String RELOADER = 'io.micronaut.configuration.kafka.streams.DevelopmentKafkaStreamsReloader'
    private static final String REBUILT = 'reload-rebuild'

    @TempDir
    Path stateDir

    void setup() {
        ReloadRebuiltTopology.contextLoaders.clear()
        ReloadRebuiltTopology.sources.clear()
        ReloadTopics.next = 'reload-rebuild-first'
    }

    void "in development mode the reloader exists, and a class change with no streams running builds nothing"() {
        given:
        ApplicationContext context = ApplicationContext.run(properties() + ['micronaut.dev.enabled': true])

        expect:
        context.containsBean(Class.forName(RELOADER))

        when:
        context.publishEvent(new ClassChangeEvent(KafkaStreamsReloaderSpec, [KafkaStreamsReloaderSpec.classLoader] as Set, KafkaStreamsReloaderSpec.classLoader, [], ReloadStrategy.RELOAD))
        context.publishEvent(new ClassChangeEvent(KafkaStreamsReloaderSpec, [] as Set, KafkaStreamsReloaderSpec.classLoader, [], ReloadStrategy.RESTART))

        then:
        noExceptionThrown()

        cleanup:
        context.close()
    }

    void "an in-place change of a superclass whose method a topology factory inherits touches the topology, and an unrelated change does not"() {
        given:
        ApplicationContext context = ApplicationContext.run(properties() + ['micronaut.dev.enabled': true, 'spec.name': 'KafkaStreamsReloaderSpec'])
        def reloader = context.getBean(Class.forName(RELOADER))

        expect: 'the topology bean is built by a factory that inherits the method that names its source topic'
        context.getBeanDefinitions(KStream).any { it.declaringType.orElse(null) == ReloadInheritingTopology }

        and:
        reloader.affectsTopology(inPlace(ReloadTopologyBase))
        reloader.affectsTopology(inPlace(ReloadInheritingTopology))
        !reloader.affectsTopology(inPlace(ReloadUnrelated))

        cleanup:
        context.close()
    }

    void "in development mode a rebuild builds the streams again with the classloader of the context as the context classloader"() {
        given:
        ApplicationContext context = rebuildContext()
        KafkaStreams first = streams(context)
        Thread thread = Thread.currentThread()
        ClassLoader previous = thread.contextClassLoader
        // the thread that applies a reload has the classloader of the runtime, not the application's
        ClassLoader runtimeLoader = new URLClassLoader(new URL[0], (ClassLoader) null)

        expect:
        ReloadRebuiltTopology.contextLoaders.size() == 1

        when: 'the factory of the topology is redefined in place'
        thread.contextClassLoader = runtimeLoader
        context.publishEvent(inPlace(ReloadRebuiltTopology))

        then: 'the streams were built again with the classloader of the context, and the thread has its own back'
        !streams(context).is(first)
        first.state() == KafkaStreams.State.NOT_RUNNING
        ReloadRebuiltTopology.contextLoaders.size() == 2
        ReloadRebuiltTopology.contextLoaders.last().is(context.classLoader)
        thread.contextClassLoader.is(runtimeLoader)

        cleanup:
        thread.contextClassLoader = previous
        context.close()
    }

    void "in development mode an in-place change of a bean a topology received creates it again before the topology is built again"() {
        given:
        ApplicationContext context = rebuildContext()
        ReloadTopics topics = context.getBean(ReloadTopics)
        KafkaStreams first = streams(context)

        expect:
        ReloadRebuiltTopology.sources == ['reload-rebuild-first']

        when: 'the bean that names the source topic is redefined in place, its constructor naming another topic'
        ReloadTopics.next = 'reload-rebuild-second'
        context.publishEvent(inPlace(ReloadTopics))

        then: 'it was created again, and the topology built again reads the topic it names now'
        !context.getBean(ReloadTopics).is(topics)
        !streams(context).is(first)
        first.state() == KafkaStreams.State.NOT_RUNNING
        ReloadRebuiltTopology.sources == ['reload-rebuild-first', 'reload-rebuild-second']

        cleanup:
        context.close()
    }

    void "outside development mode there is no reloader"() {
        given:
        ApplicationContext context = ApplicationContext.run(properties())

        expect:
        !context.containsBean(Class.forName(RELOADER))

        cleanup:
        context.close()
    }

    private static ClassChangeEvent inPlace(Class<?> type) {
        return new ClassChangeEvent(KafkaStreamsReloaderSpec, [] as Set, KafkaStreamsReloaderSpec.classLoader, [new ClassChange(type.name, ClassChange.Kind.MODIFIED)], ReloadStrategy.RELOAD)
    }

    // streams built but not started, which need no broker: those of the other topologies of the test sources too,
    // each in a state directory of its own
    private ApplicationContext rebuildContext() {
        Map<String, Object> streams = properties() + [
            'micronaut.dev.enabled': true,
            'spec.name'            : 'KafkaStreamsReloaderSpec.rebuild',
            'kafka.streams.enabled': true,
        ]
        for (String name : [REBUILT, 'default', 'my-stream', 'optimization-on', 'optimization-off', 'start-kafka-streams-off']) {
            streams.put('kafka.streams.' + name + '.application.id', name + '-' + UUID.randomUUID())
            streams.put('kafka.streams.' + name + '.start-kafka-streams', false)
            streams.put('kafka.streams.' + name + '.state.dir', stateDir.resolve(name).toString())
        }
        return ApplicationContext.builder().properties(streams).beanDependencyTrackingEnabled(true).start()
    }

    private static KafkaStreams streams(ApplicationContext context) {
        return context.getBean(KafkaStreams, Qualifiers.byName(REBUILT))
    }

    private static Map<String, Object> properties() {
        return ['kafka.bootstrap.servers': 'localhost:9', 'kafka.health.enabled': false, 'kafka.streams.enabled': false, 'kafka.test.initializer.enabled': false]
    }
}

abstract class ReloadTopologyBase {
    String sourceTopic() {
        return 'reload-spec-in'
    }
}

@Factory
@Requires(property = 'spec.name', value = 'KafkaStreamsReloaderSpec')
class ReloadInheritingTopology extends ReloadTopologyBase {
    @Singleton
    @Named('reload-spec')
    KStream<String, String> stream(@Named('reload-spec') ConfiguredStreamBuilder builder) {
        return builder.stream(sourceTopic())
    }
}

class ReloadUnrelated {
}

@Factory
@Requires(property = 'spec.name', value = 'KafkaStreamsReloaderSpec.rebuild')
class ReloadRebuiltTopology {
    // the context classloader of the thread each topology was built on, through which Kafka loads the classes its configuration names
    static final List<ClassLoader> contextLoaders = new CopyOnWriteArrayList<>()
    // the source topic of each topology built
    static final List<String> sources = new CopyOnWriteArrayList<>()

    @Singleton
    @Named('reload-rebuild')
    KStream<String, String> stream(@Named('reload-rebuild') ConfiguredStreamBuilder builder, ReloadTopics topics) {
        contextLoaders.add(Thread.currentThread().contextClassLoader)
        sources.add(topics.source)
        builder.configuration.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().class.name)
        builder.configuration.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().class.name)
        return builder.stream(topics.source)
    }
}

/**
 * Stores the topic it names as it is created, as a bean whose constructor computes a topic name does: a change of the
 * constructor reaches the topology only through a new instance.
 */
@Singleton
@Requires(property = 'spec.name', value = 'KafkaStreamsReloaderSpec.rebuild')
class ReloadTopics {
    static volatile String next = 'reload-rebuild-first'

    final String source = next
}
