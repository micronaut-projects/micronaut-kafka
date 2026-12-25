from micronaut.context.annotation import Property
from micronaut.test.extensions.junit5.annotation import MicronautTest
from org.apache.kafka.clients.producer import MockProducer
from org.apache.kafka.common import KafkaException
from org.apache.kafka.common.errors import TimeoutException
from org.apache.kafka.common.serialization import StringSerializer
from org.junit.jupiter.api import Test

from .TransactionalProducer import TransactionalProducer


# Creates a producer when there is none, as the registry of Micronaut Kafka does.
class MockRegistry:

    def __init__(self):
        self.created = []
        self.current = None

    def getTransactionalProducer(self, client_id, transactional_id, key_type, value_type):
        if self.current is None:
            self.current = MockProducer(True, None, StringSerializer(), StringSerializer())
            self.current.initTransactions()
            self.created.append(self.current)
        return self.current

    def close(self, producer) -> None:
        self.current = None
        producer.close()


@MicronautTest
@Property(name="kafka.enabled", value="false")
class TransactionalProducerTest:

    @Test
    def test_failed_send_retires_the_producer(self):
        registry, producer = self.send_first_message()
        registry.created[0].sendException = KafkaException("send failed")

        assert self.failure_of(producer) == "send failed"
        assert registry.created[0].closed()

        producer.send("second")
        assert self.committed(registry.created[0]) == ["first"]
        assert self.committed(registry.created[1]) == ["second"]

    @Test
    def test_fenced_producer_is_retired(self):
        registry, producer = self.send_first_message()
        registry.created[0].fenceProducer()

        assert self.failure_of(producer) is not None

        producer.send("second")
        assert self.committed(registry.created[1]) == ["second"]

    @Test
    def test_failed_commit_retires_the_producer(self):
        for failure in [KafkaException("commit failed"), TimeoutException("commit timed out")]:
            registry, producer = self.send_first_message()
            registry.created[0].commitTransactionException = failure

            assert self.failure_of(producer) == failure.getMessage()
            assert not registry.created[0].transactionAborted()
            assert registry.created[0].closed()

            producer.send("second")
            assert self.committed(registry.created[1]) == ["second"]

    @Test
    def test_failed_close_does_not_hide_the_failed_commit(self):
        registry, producer = self.send_first_message()
        registry.created[0].commitTransactionException = KafkaException("commit failed")
        registry.created[0].closeException = KafkaException("close failed")

        assert self.failure_of(producer) == "commit failed"

        producer.send("second")
        assert self.committed(registry.created[1]) == ["second"]

    @staticmethod
    def send_first_message():
        registry = MockRegistry()
        producer = TransactionalProducer(registry)
        producer.send("first")
        return registry, producer

    @staticmethod
    def failure_of(producer):
        try:
            producer.send("lost")
        except KafkaException as e:
            return e.getMessage()
        return None

    @staticmethod
    def committed(kafka):
        return [message.value() for message in kafka.history()]
