package io.micronaut.kafka.docs.producer.config

import org.apache.kafka.clients.producer.MockProducer
import org.apache.kafka.common.KafkaException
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
}
