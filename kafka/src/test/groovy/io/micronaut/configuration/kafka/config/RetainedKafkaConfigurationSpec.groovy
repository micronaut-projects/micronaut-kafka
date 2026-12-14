package io.micronaut.configuration.kafka.config

import io.micronaut.configuration.kafka.admin.AdminClientFactory
import io.micronaut.context.ApplicationContext
import io.micronaut.context.annotation.Factory
import io.micronaut.context.annotation.Replaces
import io.micronaut.context.annotation.Requires
import io.micronaut.context.annotation.Retain
import io.micronaut.context.env.Environment
import io.micronaut.context.event.BeanCreatedEvent
import io.micronaut.context.event.BeanCreatedEventListener
import io.micronaut.core.convert.ConversionContext
import io.micronaut.core.convert.TypeConverter
import io.micronaut.context.env.MapPropertySource
import io.micronaut.context.env.PropertySource
import io.micronaut.inject.BeanDefinition
import jakarta.inject.Singleton
import org.apache.kafka.clients.admin.Admin
import org.apache.kafka.clients.admin.AdminClient
import spock.lang.AutoCleanup
import spock.lang.Specification

import java.lang.reflect.InvocationHandler
import java.lang.reflect.Proxy

class RetainedKafkaConfigurationSpec extends Specification {

    @AutoCleanup
    ApplicationContext context

    private static final Map<String, Object> PROPERTIES = [
        'kafka.bootstrap.servers'         : ['localhost:9092', 'localhost:9093'],
        'kafka.health.enabled'            : false,
        'kafka.ssl.endpoint.identification.algorithm': '${kafka.algorithm-name}',
        'kafka.algorithm-name'            : 'https',
        'kafka.request.timeout.ms'        : 20000,
        'kafka.someCamelCase.key'         : 'camel',
        'kafka.indexed[0]'                : 'zero',
        'kafka.indexed[1]'                : 'one',
        'kafka.nested'                    : [deep: [value: 'nested']],
        'kafka.producers.default.acks'    : 'left-out',
        'kafka.streams.default.num'       : 'left-out',
        'kafka.embedded.enabled'          : false,
    ]

    void "in development mode the retained configuration holds what the default configuration holds"() {
        given:
        context = ApplicationContext.builder()
            .properties(PROPERTIES + ['micronaut.dev.enabled': true])
            .propertySources(new MapPropertySource('env', [KAFKA_SASL_MECHANISM: 'PLAIN']) {
                @Override
                PropertySource.PropertyConvention getConvention() {
                    PropertySource.PropertyConvention.ENVIRONMENT_VARIABLE
                }
            })
            .start()

        when:
        Properties retained = context.getBean(RetainedKafkaConfiguration).config
        Properties production = context.getBean(KafkaDefaultConfiguration).config

        then: 'the keys the environment resolves, the environment variables among them, and their values'
        retained == production
        retained['bootstrap.servers'] == 'localhost:9092,localhost:9093'
        retained['sasl.mechanism'] == 'PLAIN'
        retained['ssl.endpoint.identification.algorithm'] == 'https'
        retained['security.protocol'] == 'SSL'
        !retained.containsKey('producers.default.acks')
    }

    void "in development mode the bootstrap servers default as they do in the default configuration"() {
        given:
        context = ApplicationContext.run(['kafka.health.enabled': false, 'micronaut.dev.enabled': true])

        expect:
        context.getBean(RetainedKafkaConfiguration).config == context.getBean(KafkaDefaultConfiguration).config
        context.getBean(RetainedKafkaConfiguration).config['bootstrap.servers'] == AbstractKafkaConfiguration.DEFAULT_BOOTSTRAP_SERVERS
    }

    void "the retained configuration is only exposed under its own type, and the admin client is built from it"() {
        given:
        context = ApplicationContext.run(['kafka.health.enabled': false, 'micronaut.dev.enabled': true])

        expect:
        context.getBeansOfType(AbstractKafkaConfiguration).every { it !instanceof RetainedKafkaConfiguration }
        context.getBeanDefinition(AdminClient).requiredComponents.contains(RetainedKafkaConfiguration)
        !context.getBeanDefinition(AdminClient).requiredComponents.contains(KafkaDefaultConfiguration)
    }

    void "outside development mode there is no retained configuration, and the admin client is built from the default one"() {
        given:
        context = ApplicationContext.run(['kafka.health.enabled': false, 'kafka.bootstrap.servers': 'localhost:9092'])

        expect:
        !context.containsBean(RetainedKafkaConfiguration)
        context.getBeanDefinition(AdminClient).requiredComponents.contains(KafkaDefaultConfiguration)
    }

    void "in development mode, when a listener of #target changes the Kafka configuration, the admin client is built from it and not retained"() {
        given:
        context = ApplicationContext.run(['kafka.health.enabled': false, 'kafka.bootstrap.servers': 'localhost:9092',
                                          'spec.name': specName, 'micronaut.dev.enabled': true])
        BeanDefinition<AdminClient> definition = context.getBeanDefinition(AdminClient)

        expect: 'the configuration the consumers and producers use has the bootstrap servers the listener set'
        context.getBean(KafkaDefaultConfiguration).config['bootstrap.servers'] == 'localhost:19092'
        context.getBean(RetainedKafkaConfiguration).config['bootstrap.servers'] == 'localhost:9092'

        and: 'the admin client is built from that configuration, as outside development mode, and is not retained'
        definition.requiredComponents.contains(KafkaDefaultConfiguration)
        !definition.requiredComponents.contains(RetainedKafkaConfiguration)
        !definition.hasAnnotation(Retain)
        context.getBean(AdminClient) != null

        where:
        target                       | specName
        'the Kafka configuration'    | 'RetainedKafkaConfigurationSpec.listener'
        'Object, checking the type'  | 'RetainedKafkaConfigurationSpec.objectListener'
    }

    void "in development mode, when a bean replaces the Kafka configuration, the admin client is built from it and not retained"() {
        given:
        context = ApplicationContext.run(['kafka.health.enabled': false, 'kafka.bootstrap.servers': 'localhost:9092',
                                          'spec.name': 'RetainedKafkaConfigurationSpec.replacement', 'micronaut.dev.enabled': true])
        BeanDefinition<AdminClient> definition = context.getBeanDefinition(AdminClient)

        expect:
        context.getBean(KafkaDefaultConfiguration) instanceof ReplacingKafkaConfiguration
        definition.requiredComponents.contains(KafkaDefaultConfiguration)
        !definition.hasAnnotation(Retain)
    }

    void "in development mode, when a factory method replaces the Kafka configuration, the admin client is built from the Kafka configuration bean and not retained"() {
        given:
        context = ApplicationContext.run(['kafka.health.enabled': false, 'kafka.bootstrap.servers': 'localhost:9092',
                                          'spec.name': 'RetainedKafkaConfigurationSpec.factory', 'micronaut.dev.enabled': true])
        BeanDefinition<AdminClient> definition = context.getBeanDefinition(AdminClient)

        expect:
        context.getBean(KafkaDefaultConfiguration).config['bootstrap.servers'] == 'localhost:19092'
        definition.requiredComponents.contains(KafkaDefaultConfiguration)
        !definition.hasAnnotation(Retain)
    }

    void "in development mode, when a converter of the application changes a value under kafka, the admin client is built from the Kafka configuration bean and not retained"() {
        given: 'a typed bootstrap servers value whose toString() is not what the converter of the application gives'
        context = ApplicationContext.run(['kafka.health.enabled': false, 'kafka.bootstrap.servers': new Servers('localhost:19092'),
                                          'spec.name': 'RetainedKafkaConfigurationSpec.converter', 'micronaut.dev.enabled': true])
        BeanDefinition<AdminClient> definition = context.getBeanDefinition(AdminClient)

        expect: 'the consumers and producers use the converted value'
        context.getBean(KafkaDefaultConfiguration).config['bootstrap.servers'] == 'localhost:19092'
        context.getBean(RetainedKafkaConfiguration).config['bootstrap.servers'] == 'Servers(localhost:19092)'

        and: 'the admin client is built from that configuration and is not retained'
        definition.requiredComponents.contains(KafkaDefaultConfiguration)
        !definition.requiredComponents.contains(RetainedKafkaConfiguration)
        !definition.hasAnnotation(Retain)
    }

    void "in development mode, when a property source supplies a map for kafka as a whole, the admin client is built from the Kafka configuration bean the consumers and producers use, and not retained"() {
        given: 'the bootstrap servers in a nested map, which the property the retained configuration receives resolves to as it is'
        context = ApplicationContext.builder()
            .properties(['kafka.health.enabled': false, 'micronaut.dev.enabled': true])
            .propertySources(MapPropertySource.of('nested', [kafka: [bootstrap: [servers: 'localhost:9001']]]))
            .start()
        BeanDefinition<AdminClient> definition = context.getBeanDefinition(AdminClient)

        expect: 'the consumers and producers use the bootstrap servers of the map'
        context.getBean(KafkaDefaultConfiguration).config['bootstrap.servers'] == 'localhost:9001'
        context.getBean(AbstractKafkaConsumerConfiguration).config['bootstrap.servers'] == 'localhost:9001'
        context.getBean(AbstractKafkaProducerConfiguration).config['bootstrap.servers'] == 'localhost:9001'
        !context.getBean(RetainedKafkaConfiguration).holdsWhatIsConfigured(context.environment)

        and: 'the admin client is built from the same configuration, and is not retained'
        definition.requiredComponents.contains(KafkaDefaultConfiguration)
        !definition.requiredComponents.contains(RetainedKafkaConfiguration)
        !definition.hasAnnotation(Retain)
        context.getBean(AdminClient) != null
    }

    void "in development mode, with nothing that changes the Kafka configuration, the admin client is built from the retained one and retained"() {
        given:
        context = ApplicationContext.run(['kafka.health.enabled': false, 'kafka.bootstrap.servers': 'localhost:9092', 'micronaut.dev.enabled': true])

        expect:
        context.getBean(RetainedKafkaConfiguration).holdsWhatIsConfigured(context.environment)
        context.getBeanDefinition(AdminClient).hasAnnotation(Retain)
    }

    void "an admin client that replaces the one of the factory replaces it with development mode on or off (dev: #development)"() {
        given:
        context = ApplicationContext.run(['kafka.health.enabled': false, 'kafka.bootstrap.servers': 'localhost:9092',
                                          'spec.name': 'RetainedKafkaConfigurationSpec', 'micronaut.dev.enabled': development])

        expect:
        context.getBean(Admin).is(context.getBean(ReplacingAdminFactory).admin)

        where:
        development << [true, false]
    }

    @Factory
    @Requires(property = 'spec.name', value = 'RetainedKafkaConfigurationSpec')
    static class ReplacingAdminFactory {

        final Admin admin = Proxy.newProxyInstance(Admin.classLoader, [Admin] as Class[], { proxy, method, args -> null } as InvocationHandler) as Admin

        @Singleton
        @Replaces(bean = AdminClient, factory = AdminClientFactory)
        Admin replacingAdmin() {
            admin
        }
    }

    @Singleton
    @Requires(property = 'spec.name', value = 'RetainedKafkaConfigurationSpec.listener')
    static class BootstrapServersListener implements BeanCreatedEventListener<KafkaDefaultConfiguration> {
        @Override
        KafkaDefaultConfiguration onCreated(BeanCreatedEvent<KafkaDefaultConfiguration> event) {
            event.bean.config['bootstrap.servers'] = 'localhost:19092'
            return event.bean
        }
    }

    @Singleton
    @Requires(property = 'spec.name', value = 'RetainedKafkaConfigurationSpec.objectListener')
    static class ObjectBootstrapServersListener implements BeanCreatedEventListener<Object> {
        @Override
        Object onCreated(BeanCreatedEvent<Object> event) {
            if (event.bean instanceof KafkaDefaultConfiguration) {
                ((KafkaDefaultConfiguration) event.bean).config['bootstrap.servers'] = 'localhost:19092'
            }
            return event.bean
        }
    }

    static class Servers {
        final String address

        Servers(String address) {
            this.address = address
        }

        @Override
        String toString() {
            "Servers($address)"
        }
    }

    @Singleton
    @Requires(property = 'spec.name', value = 'RetainedKafkaConfigurationSpec.converter')
    static class ServersConverter implements TypeConverter<Servers, String> {
        @Override
        Optional<String> convert(Servers object, Class<String> targetType, ConversionContext context) {
            Optional.of(object.address)
        }
    }

    @Singleton
    @Replaces(KafkaDefaultConfiguration)
    @Requires(property = 'spec.name', value = 'RetainedKafkaConfigurationSpec.replacement')
    static class ReplacingKafkaConfiguration extends KafkaDefaultConfiguration {
        ReplacingKafkaConfiguration(Environment environment) {
            super(environment)
        }
    }

    @Factory
    @Requires(property = 'spec.name', value = 'RetainedKafkaConfigurationSpec.factory')
    static class ReplacingConfigurationFactory {
        @Singleton
        @Replaces(KafkaDefaultConfiguration)
        KafkaDefaultConfiguration configuration(Environment environment) {
            KafkaDefaultConfiguration configuration = new KafkaDefaultConfiguration(environment)
            configuration.config['bootstrap.servers'] = 'localhost:19092'
            return configuration
        }
    }
}
