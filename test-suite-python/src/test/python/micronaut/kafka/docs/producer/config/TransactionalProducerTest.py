from micronaut.context.annotation import Property
from micronaut.test.extensions.junit5.annotation import MicronautTest
from org.apache.kafka.clients.producer import MockProducer
from org.apache.kafka.common import KafkaException
from org.apache.kafka.common.errors import TimeoutException
from org.apache.kafka.common.serialization import StringSerializer
from org.junit.jupiter.api import Test

from .TransactionalProducer import TransactionalProducer


# The first commit times out.
class SlowProducer:

    def __init__(self, producer):
        self.producer = producer
        self.timed_out = False

    def __getattr__(self, name):
        return getattr(self.producer, name)

    def commitTransaction(self) -> None:
        if not self.timed_out:
            self.timed_out = True
            raise TimeoutException("commit timed out")
        self.producer.commitTransaction()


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

    @Test
    def test_commit_is_tried_again_after_a_timeout(self):
        kafka = SlowProducer(self.create_kafka_producer())

        TransactionalProducer(kafka).send("hello")

        assert kafka.transactionCommitted()
        assert not kafka.closed()

    @Test
    def test_unknown_commit_is_not_aborted(self):
        kafka = self.create_kafka_producer()
        kafka.commitTransactionException = TimeoutException("commit timed out")

        message = None
        try:
            TransactionalProducer(kafka).send("hello")
        except TimeoutException as e:
            message = e.getMessage()

        assert message == "commit timed out"
        assert not kafka.transactionAborted()
        assert kafka.closed()

    @Test
    def test_failed_close_does_not_hide_the_failed_commit(self):
        kafka = self.create_kafka_producer()
        kafka.commitTransactionException = TimeoutException("commit timed out")
        kafka.closeException = KafkaException("close failed")

        message = None
        try:
            TransactionalProducer(kafka).send("hello")
        except KafkaException as e:
            message = e.getMessage()

        assert message == "commit timed out"

    @Test
    def test_producer_can_be_used_again_after_a_failed_send(self):
        kafka = self.create_kafka_producer()
        kafka.sendException = TimeoutException("no metadata")
        producer = TransactionalProducer(kafka)

        message = None
        try:
            producer.send("hello")
        except TimeoutException as e:
            message = e.getMessage()

        assert message == "no metadata"
        assert kafka.transactionAborted()
        assert not kafka.closed()

        kafka.sendException = None
        producer.send("again")
        assert kafka.transactionCommitted()
        assert kafka.history().get(0).value() == "again"

    @staticmethod
    def create_kafka_producer() -> MockProducer:
        kafka = MockProducer(True, None, StringSerializer(), StringSerializer())
        kafka.initTransactions()
        return kafka
