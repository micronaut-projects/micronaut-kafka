package io.micronaut.configuration.kafka.processor

import io.micronaut.configuration.kafka.admin.AdminClientFactory
import io.micronaut.context.ApplicationContext
import io.micronaut.context.BeanContext
import io.micronaut.context.BeanRegistration
import io.micronaut.context.reload.BeanRetentionPolicy
import io.micronaut.inject.BeanDefinition
import io.micronaut.inject.BeanIdentifier
import org.apache.kafka.clients.admin.AdminClient
import spock.lang.AutoCleanup
import spock.lang.Specification

/**
 * The retention decision of the development reloader over the admin client, without a broker: the client is refused
 * while the configuration of the admin client names a class the application defines.
 */
class DevelopmentKafkaReloaderSpec extends Specification {

    private static final String APPLICATION_CLASS = ApplicationDefined.name

    @AutoCleanup
    ApplicationContext context

    void "a bean other than the admin client of the factory is left to the other policies"() {
        given:
        DevelopmentKafkaReloader reloader = reloader(['kafka.client.id': APPLICATION_CLASS], applicationLoader())

        expect:
        reloader.decide(registration(String, AdminClientFactory)) == BeanRetentionPolicy.Decision.ABSTAIN
        reloader.decide(registration(AdminClient, DevelopmentKafkaReloaderSpec)) == BeanRetentionPolicy.Decision.ABSTAIN
        reloader.decide(registration(AdminClient, null)) == BeanRetentionPolicy.Decision.ABSTAIN
    }

    void "the admin client is kept while its configuration names only classes of the Kafka classpath, or none"() {
        given:
        DevelopmentKafkaReloader reloader = reloader(properties, applicationLoader())

        expect:
        reloader.decide(adminClient()) == BeanRetentionPolicy.Decision.ABSTAIN

        where:
        properties << [
            ['kafka.client.id': 'reload'],
            ['kafka.sasl.jaas.config': 'org.apache.kafka.common.security.plain.PlainLoginModule required username="user" password="secret";'],
            ['kafka.metric.reporters': 'org.apache.kafka.common.metrics.JmxReporter, java.lang.String, not.a.LoadedClass'],
            ['kafka.interceptor.classes': [String, 'java.lang.Integer']],
            ['kafka.interceptor.classes': [String, Integer] as Class[]],
            ['kafka.consumers.reload.key.deserializer': APPLICATION_CLASS],
        ]
    }

    void "the admin client is refused while its configuration names a class of the application: #description"() {
        given:
        DevelopmentKafkaReloader reloader = reloader(['kafka.bootstrap.servers': 'localhost:9', (key): value], applicationLoader())

        expect:
        reloader.decide(adminClient()) == BeanRetentionPolicy.Decision.REFUSE

        where:
        description                   | key                        | value
        'a class name'                | 'kafka.metric.reporters'   | "org.apache.kafka.common.metrics.JmxReporter,$APPLICATION_CLASS"
        'a login module of JAAS'      | 'kafka.sasl.jaas.config'   | "$APPLICATION_CLASS required username=\"user\";"
        'a class'                     | 'kafka.metric.reporters'   | applicationLoader().loadClass(APPLICATION_CLASS)
        'a list of class names'       | 'kafka.interceptor.classes'| ['java.lang.String', APPLICATION_CLASS]
        'an array of classes'         | 'kafka.interceptor.classes'| [String, applicationLoader().loadClass(APPLICATION_CLASS)] as Class[]
    }

    void "a context that is not an application context has no configuration to name a class"() {
        given:
        DevelopmentKafkaReloader reloader = new DevelopmentKafkaReloader(Stub(BeanContext))

        expect:
        reloader.decide(adminClient()) == BeanRetentionPolicy.Decision.ABSTAIN
    }

    // the module is off, so that the listeners of the other specs start no consumers: the reloader reads the
    // configuration only
    private DevelopmentKafkaReloader reloader(Map<String, Object> properties, ClassLoader classLoader) {
        context = ApplicationContext.builder()
            .classLoader(classLoader)
            .properties(['kafka.enabled': false] + properties)
            .start()
        return new DevelopmentKafkaReloader(context)
    }

    private BeanRegistration<?> adminClient() {
        return registration(AdminClient, AdminClientFactory)
    }

    private BeanRegistration<?> registration(Class<?> beanType, Class<?> declaringType) {
        BeanDefinition<?> definition = Stub(BeanDefinition) {
            getBeanType() >> beanType
            getDeclaringType() >> Optional.ofNullable(declaringType)
        }
        return new BeanRegistration(BeanIdentifier.of('bean'), definition, new Object())
    }

    /**
     * A classloader that defines {@link ApplicationDefined} itself, as a generation loader of the application does,
     * and delegates every other class to the loader of the Kafka clients.
     */
    private static ClassLoader applicationLoader() {
        return new ClassLoader(DevelopmentKafkaReloaderSpec.classLoader) {
            @Override
            protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
                if (name != APPLICATION_CLASS) {
                    return super.loadClass(name, resolve)
                }
                synchronized (getClassLoadingLock(name)) {
                    Class<?> loaded = findLoadedClass(name)
                    if (loaded == null) {
                        byte[] bytes = DevelopmentKafkaReloaderSpec.classLoader
                            .getResourceAsStream(name.replace('.', '/') + '.class').withCloseable { it.readAllBytes() }
                        loaded = defineClass(name, bytes, 0, bytes.length)
                    }
                    return loaded
                }
            }
        }
    }

    static class ApplicationDefined {
    }
}
