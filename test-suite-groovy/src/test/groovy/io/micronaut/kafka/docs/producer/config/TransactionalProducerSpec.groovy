package io.micronaut.kafka.docs.producer.config

import io.micronaut.configuration.kafka.DefaultProducerFactory
import io.micronaut.configuration.kafka.ProducerFactory
import io.micronaut.configuration.kafka.TransactionalProducerRegistry
import io.micronaut.context.ApplicationContext
import io.micronaut.context.annotation.Replaces
import io.micronaut.context.annotation.Requires
import jakarta.inject.Singleton
import org.apache.kafka.clients.producer.MockProducer
import org.apache.kafka.clients.producer.Producer
import org.apache.kafka.common.KafkaException
import org.apache.kafka.common.errors.InterruptException
import org.apache.kafka.common.errors.ProducerFencedException
import org.apache.kafka.common.errors.TimeoutException
import org.apache.kafka.common.serialization.Serializer
import org.apache.kafka.common.serialization.StringSerializer
import spock.lang.AutoCleanup
import spock.lang.Specification

class TransactionalProducerSpec extends Specification {

    @AutoCleanup
    ApplicationContext context = ApplicationContext.run('kafka.enabled': true, 'spec.name': 'TransactionalProducerTest')
    List<MockProducer> created = context.getBean(MockProducerFactory).created
    TransactionalProducer producer = context.getBean(TransactionalProducer)

    void "a failed send retires the producer"() {
        given:
        producer.send('first')
        def failure = new KafkaException('send failed')
        created[0].sendException = failure

        when:
        producer.send('lost')

        then:
        def e = thrown(KafkaException)
        e.is(failure)
        created[0].closed()

        when:
        producer.send('second')

        then:
        created[0].history()*.value() == ['first']
        created[1].history()*.value() == ['second']
    }

    void "a fenced producer is retired"() {
        given:
        producer.send('first')
        created[0].fenceProducer()

        when:
        producer.send('lost')

        then:
        thrown(ProducerFencedException)

        when:
        producer.send('second')

        then:
        created[1].history()*.value() == ['second']
    }

    void "a failed commit retires the producer"() {
        given:
        producer.send('first')
        created[0].commitTransactionException = failure

        when:
        producer.send('lost')

        then:
        def e = thrown(KafkaException)
        e.is(failure)
        !created[0].transactionAborted()
        created[0].closed()

        when:
        producer.send('second')

        then:
        created[1].history()*.value() == ['second']

        where:
        failure << [new KafkaException('commit failed'), new TimeoutException('commit timed out')]
    }

    void "an interrupted commit retires the producer"() {
        given:
        producer.send('first')
        def failure = new InterruptException('commit interrupted') // interrupts this thread
        created[0].commitTransactionException = failure

        when:
        def interrupted = false
        try {
            producer.send('lost')
        } finally {
            interrupted = Thread.interrupted()
        }

        then:
        def e = thrown(InterruptException)
        e.is(failure)
        interrupted
        !created[0].transactionAborted()
        created[0].closed()

        when:
        producer.send('second')

        then:
        created[1].history()*.value() == ['second']
    }

    void "a failed close does not hide the failed commit"() {
        given:
        def kafka = new MockProducer<>(true, null, new StringSerializer(), new StringSerializer())
        kafka.initTransactions()
        def failure = new KafkaException('commit failed')
        def closeFailure = new KafkaException('close failed')
        kafka.commitTransactionException = failure
        kafka.closeException = closeFailure
        def registry = Mock(TransactionalProducerRegistry)

        when:
        new TransactionalProducer(registry).send('hello')

        then:
        1 * registry.getTransactionalProducer(*_) >> kafka
        1 * registry.close(kafka)
        def e = thrown(KafkaException)
        e.is(failure)
        e.suppressed[0].is(closeFailure)
    }

    @Requires(property = 'spec.name', value = 'TransactionalProducerTest')
    @Singleton
    @Replaces(DefaultProducerFactory)
    static class MockProducerFactory implements ProducerFactory {

        final List<MockProducer> created = []

        @Override
        <K, V> Producer<K, V> createProducer(Properties config, Serializer<K> ks, Serializer<V> vs) {
            def producer = new MockProducer<K, V>(true, null, ks, vs)
            created << producer
            return producer
        }
    }
}
