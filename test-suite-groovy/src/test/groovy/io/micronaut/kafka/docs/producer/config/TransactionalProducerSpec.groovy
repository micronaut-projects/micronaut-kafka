package io.micronaut.kafka.docs.producer.config

import org.apache.kafka.clients.producer.MockProducer
import org.apache.kafka.common.KafkaException
import org.apache.kafka.common.errors.InterruptException
import org.apache.kafka.common.errors.TimeoutException
import org.apache.kafka.common.serialization.StringSerializer
import spock.lang.Specification

class TransactionalProducerSpec extends Specification {

    MockProducer<String, String> kafka = new MockProducer<>(true, null, new StringSerializer(), new StringSerializer())
    TransactionalProducer producer = new TransactionalProducer(kafka)

    void setup() {
        kafka.initTransactions()
    }

    void "a message is committed"() {
        when:
        producer.send('hello')

        then:
        kafka.transactionCommitted()
        kafka.history()[0].value() == 'hello'
    }

    void "a failed commit is aborted and reported"() {
        given:
        def failure = new KafkaException('commit failed')
        kafka.commitTransactionException = failure

        when:
        producer.send('hello')

        then:
        def e = thrown(KafkaException)
        e.is(failure)
        kafka.transactionAborted()
        kafka.history().empty
    }

    void "a failed abort does not hide the failed commit"() {
        given:
        def failure = new KafkaException('commit failed')
        def abortFailure = new KafkaException('abort failed')
        kafka.commitTransactionException = failure
        kafka.abortTransactionException = abortFailure

        when:
        producer.send('hello')

        then:
        def e = thrown(KafkaException)
        e.is(failure)
        e.suppressed[0].is(abortFailure)
    }

    void "the commit is tried again after a timeout"() {
        given:
        def slowKafka = new SlowProducer()
        slowKafka.initTransactions()

        when:
        new TransactionalProducer(slowKafka).send('hello')

        then:
        slowKafka.transactionCommitted()
        !slowKafka.closed()
    }

    void "a transaction is not aborted when the outcome of the commit is unknown"() {
        given:
        kafka.commitTransactionException = failure

        when:
        producer.send('hello')

        then:
        def e = thrown(KafkaException)
        e.is(failure)
        !kafka.transactionAborted()
        kafka.closed()

        cleanup:
        Thread.interrupted()

        where:
        failure << [new TimeoutException('commit timed out'), new InterruptException('commit interrupted')]
    }

    void "a failed close does not hide the failed commit"() {
        given:
        def failure = new TimeoutException('commit timed out')
        def closeFailure = new KafkaException('close failed')
        kafka.commitTransactionException = failure
        kafka.closeException = closeFailure

        when:
        producer.send('hello')

        then:
        def e = thrown(TimeoutException)
        e.is(failure)
        e.suppressed[0].is(closeFailure)
    }

    void "the producer can be used again after a failed send"() {
        given:
        def failure = new TimeoutException('no metadata')
        kafka.sendException = failure

        when:
        producer.send('hello')

        then:
        def e = thrown(TimeoutException)
        e.is(failure)
        kafka.transactionAborted()
        !kafka.closed()

        when:
        kafka.sendException = null
        producer.send('again')

        then:
        kafka.transactionCommitted()
        kafka.history()[0].value() == 'again'
    }

    static class SlowProducer extends MockProducer<String, String> {
        private boolean timedOut

        SlowProducer() {
            super(true, null, new StringSerializer(), new StringSerializer())
        }

        @Override
        void commitTransaction() {
            if (!timedOut) {
                timedOut = true
                throw new TimeoutException('commit timed out')
            }
            super.commitTransaction()
        }
    }
}
