from micronaut.context.annotation import Property
from micronaut.test.extensions.junit5.annotation import MicronautTest
from org.apache.kafka.clients.producer import MockProducer
from org.apache.kafka.common import KafkaException
from org.apache.kafka.common.serialization import StringSerializer
from org.junit.jupiter.api import Test

from .TransactionalProducer import TransactionalProducer


@MicronautTest
@Property(name="kafka.enabled", value="false")
class TransactionalProducerTest:

    @Test
    def test_commit(self):
        kafka = self.create_kafka_producer()

        TransactionalProducer(kafka).send("hello")

        assert kafka.transactionCommitted()
        assert kafka.history().get(0).value() == "hello"

    @Test
    def test_failed_commit_is_aborted_and_reported(self):
        kafka = self.create_kafka_producer()
        kafka.commitTransactionException = KafkaException("commit failed")

        message = None
        try:
            TransactionalProducer(kafka).send("hello")
        except KafkaException as e:
            message = e.getMessage()

        assert message == "commit failed"
        assert kafka.transactionAborted()
        assert kafka.history().isEmpty()

    @Test
    def test_failed_abort_does_not_hide_the_failed_commit(self):
        kafka = self.create_kafka_producer()
        kafka.commitTransactionException = KafkaException("commit failed")
        kafka.abortTransactionException = KafkaException("abort failed")

        message = None
        try:
            TransactionalProducer(kafka).send("hello")
        except KafkaException as e:
            message = e.getMessage()

        assert message == "commit failed"

    @staticmethod
    def create_kafka_producer() -> MockProducer:
        kafka = MockProducer(True, None, StringSerializer(), StringSerializer())
        kafka.initTransactions()
        return kafka
