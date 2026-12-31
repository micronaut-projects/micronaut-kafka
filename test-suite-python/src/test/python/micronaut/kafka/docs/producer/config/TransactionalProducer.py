# tag::clazz[]
import logging
from threading import Lock
# end::clazz[]

from jakarta.inject import Singleton
from java.time import Duration
from micronaut.configuration.kafka import TransactionalProducerRegistry
from micronaut.context.annotation import Requires
from micronaut.core.type import Argument
from org.apache.kafka.clients.producer import ProducerRecord


@Requires(property="spec.name", value="TransactionalProducerTest")
# tag::clazz[]
@Singleton
class TransactionalProducer:

    def __init__(self, registry: TransactionalProducerRegistry):
        self.registry = registry
        self.lock = Lock()

    def send(self, message: str) -> None:
        with self.lock:
            producer = self.registry.getTransactionalProducer(
                "my-client", "my-tx-id", Argument.STRING, Argument.STRING)  # <1>
            try:
                producer.beginTransaction()  # <2>
                producer.send(ProducerRecord("messages", message))
                producer.commitTransaction()  # <3>
            except Exception:
                self._retire(producer)
                raise

    def _retire(self, producer) -> None:
        try:
            try:
                producer.close(Duration.ZERO)  # <4>
            finally:
                self.registry.close(producer)
        except Exception as close_failure:
            logging.warning("Failed to close the producer: %s", close_failure)
# end::clazz[]
