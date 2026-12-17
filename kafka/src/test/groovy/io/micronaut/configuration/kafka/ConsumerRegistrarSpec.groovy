package io.micronaut.configuration.kafka

import io.micronaut.configuration.kafka.annotation.OffsetStrategy
import io.micronaut.context.ApplicationContext
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.clients.consumer.MockConsumer
import org.apache.kafka.common.TopicPartition
import spock.lang.AutoCleanup
import spock.lang.Specification
import spock.util.concurrent.PollingConditions

import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.TimeUnit

class ConsumerRegistrarSpec extends Specification {

    @AutoCleanup
    ApplicationContext context = ApplicationContext.run(['kafka.bootstrap.servers': 'localhost:9092'])
    ConsumerRegistrar registrar = context.getBean(ConsumerRegistrar)
    ConsumerRegistry registry = context.getBean(ConsumerRegistry)
    MockConsumer<String, String> consumer = new MockConsumer<>("earliest")
    TopicPartition partition = new TopicPartition("orders", 0)

    void setup() {
        consumer.schedulePollTask {
            consumer.rebalance([partition])
            consumer.updateBeginningOffsets([(partition): 0L])
            consumer.addRecord(new ConsumerRecord<>("orders", 0, 0L, "key", "value"))
        }
    }

    void "programmatic listeners use managed record delivery, commits and shutdown"() {
        given:
        def records = new LinkedBlockingQueue()

        when:
        registrar.register("billing", consumer, "orders", OffsetStrategy.SYNC_PER_RECORD, { records.add(it) }, null)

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

    void "local handler receives callback failures and duplicate ids cannot replace consumers"() {
        given:
        def errors = new LinkedBlockingQueue()
        def duplicate = new MockConsumer<>("earliest")

        when:
        registrar.register("billing", consumer, "orders", OffsetStrategy.DISABLED,
            { throw new IllegalStateException("invalid order") }, { errors.add(it) })

        then:
        errors.poll(5, TimeUnit.SECONDS)?.cause?.message == "invalid order"

        when:
        registrar.register("billing", duplicate, "other", OffsetStrategy.AUTO, {}, null)

        then:
        thrown(IllegalArgumentException)
        registry.getConsumer("billing").is(consumer)
        duplicate.subscription().empty

        cleanup:
        duplicate.close()
    }
}
