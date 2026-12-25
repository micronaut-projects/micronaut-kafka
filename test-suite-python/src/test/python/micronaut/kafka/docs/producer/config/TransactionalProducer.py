# tag::clazz[]
import logging
from threading import Lock
# end::clazz[]
from typing import Annotated

from jakarta.inject import Singleton
from java.time import Duration
from micronaut.configuration.kafka.annotation import KafkaClient
from micronaut.context.annotation import Requires
from org.apache.kafka.clients.producer import Producer, ProducerRecord
from org.apache.kafka.common.errors import InterruptException, TimeoutException


@Requires(property="spec.name", value="TransactionalProducerTest")
# tag::clazz[]
@Singleton
class TransactionalProducer:

    def __init__(self, producer: Annotated[Producer[str, str], KafkaClient(id="my-client", transactionalId="my-tx-id")]):
        self.producer = producer  # <1>
        self.lock = Lock()

    def send(self, message: str) -> None:
        with self.lock:
            self.producer.beginTransaction()  # <2>
            try:
                self.producer.send(ProducerRecord("messages", message))
                self._commit()  # <3>
            except (TimeoutException, InterruptException):
                self.producer.close(Duration.ZERO)  # <4>
                raise
            except Exception:
                try:
                    self.producer.abortTransaction()  # <5>
                except Exception as abort_failure:
                    logging.warning("Failed to abort the transaction: %s", abort_failure)
                raise

    def _commit(self) -> None:
        try:
            self.producer.commitTransaction()
        except TimeoutException:
            self.producer.commitTransaction()
# end::clazz[]
