package io.micronaut.configuration.kafka.streams.reload

import io.micronaut.configuration.kafka.streams.ConfiguredStreamBuilder
import io.micronaut.context.ApplicationContext
import io.micronaut.context.annotation.Factory
import io.micronaut.context.annotation.Requires
import io.micronaut.context.reload.ClassChange
import io.micronaut.context.reload.ClassChangeEvent
import io.micronaut.context.reload.ReloadStrategy
import jakarta.inject.Named
import jakarta.inject.Singleton
import org.apache.kafka.streams.kstream.KStream
import spock.lang.Specification

/**
 * The streams reloader exists in development mode only. The rebuild of running streams, which needs a broker, is
 * covered by the KafkaStreamsReloadTest of test-suite-dev-reload.
 */
class KafkaStreamsReloaderSpec extends Specification {

    private static final String RELOADER = 'io.micronaut.configuration.kafka.streams.DevelopmentKafkaStreamsReloader'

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
