from abc import ABC, abstractmethod
from time import sleep
from typing import Annotated, Callable

from jakarta.inject import Inject
from java.util.concurrent import ExecutionException
from micronaut.configuration.kafka.annotation import KafkaClient, KafkaPartition, Topic
from micronaut.context.annotation import Property, Requires
from micronaut.test.extensions.junit5.annotation import MicronautTest
from org.apache.kafka.clients.admin import AdminClient, NewPartitions, NewTopic
from org.apache.kafka.common.errors import TopicExistsException
from org.junit.jupiter.api import Test

from .Book import Book

GROUP = "batch-commit-test"
TOPIC = "all-the-books"
LISTENERS = 3


@Requires(property="spec.name", value="BatchManualAckSpec")
@KafkaClient
class PartitionedBookClient(ABC):

    @Topic("all-the-books")
    @abstractmethod
    def send(self, partition: Annotated[int, KafkaPartition], book: Book) -> None: ...


# Runs the three listener methods that commit the offsets of a batch themselves. They share a
# consumer group, so each one owns one of the three partitions.
@MicronautTest(environments=["kafka"])
@Property(name="spec.name", value="BatchManualAckSpec")
@Property(name="micronaut.application.name", value="batch-commit-test")
@Property(name="kafka.consumers.default.metadata.max.age.ms", value="500")
class BatchCommitTest:
    admin: Annotated[AdminClient, Inject]
    client: Annotated[PartitionedBookClient, Inject]

    @Test
    def test_each_listener_commits_its_batch(self):
        self.create_partitions()
        self.wait_until(lambda: self.assigned_listeners() == LISTENERS)

        for partition in range(LISTENERS):
            self.client.send(partition, Book("The Stand"))

        self.wait_until(lambda: self.committed_partitions() == LISTENERS)

    def create_partitions(self) -> None:
        try:
            self.admin.createTopics([NewTopic(TOPIC, LISTENERS, 1)]).all().get()
        except ExecutionException as e:
            if not isinstance(e.getCause(), TopicExistsException):
                raise
            # a listener has already created the topic
            self.admin.createPartitions({TOPIC: NewPartitions.increaseTo(LISTENERS)}).all().get()

    def assigned_listeners(self) -> int:
        try:
            group = self.admin.describeConsumerGroups([GROUP]).all().get().get(GROUP)
        except ExecutionException:
            return 0  # the group does not exist yet
        owned = [[partition.topic() for partition in member.assignment().topicPartitions()] for member in group.members()]
        return owned.count([TOPIC])

    def committed_partitions(self) -> int:
        offsets = self.admin.listConsumerGroupOffsets(GROUP).partitionsToOffsetAndMetadata().get()
        return sum(1 for entry in offsets.entrySet() if entry.getKey().topic() == TOPIC and entry.getValue().offset() > 0)

    @staticmethod
    def wait_until(condition: Callable[[], bool]) -> None:
        for _ in range(600):
            if condition():
                return
            sleep(0.1)
        assert condition()
