/*
 * Copyright 2017-2026 original authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.micronaut.configuration.kafka;

import org.apache.kafka.clients.consumer.CommitFailedException;
import org.apache.kafka.clients.consumer.ConsumerGroupMetadata;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.Callback;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.InvalidPidMappingException;
import org.apache.kafka.common.errors.InterruptException;
import org.apache.kafka.common.errors.TransactionAbortedException;
import org.apache.kafka.common.serialization.StringSerializer;
import org.awaitility.Awaitility;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.lang.reflect.Field;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The Kafka client runs the callbacks of the records on its sender thread, and several of its methods wait for that
 * thread. The callbacks must not wait for the thread that called such a method.
 */
@Timeout(value = 10, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class RecoveringTransactionalProducerLockTest {
    private static final List<KafkaException> RECOVERY_FAILURES =
        List.of(new KafkaException("init failed"), new InvalidPidMappingException("expired again"));

    @Test
    void flushCompletesPendingSends() throws Exception {
        SenderThreadProducer kafka = new SenderThreadProducer(false);
        Producer<String, String> producer = startTransaction(kafka);
        CompletableFuture<RecordMetadata> callback = new CompletableFuture<>();
        Future<RecordMetadata> sent = producer.send(message("first"), (metadata, exception) -> callback.complete(metadata));

        producer.flush();

        assertTrue(sent.isDone());
        assertNotNull(sent.get());
        assertSame(sent.get(), callback.get());
        producer.commitTransaction();
        assertTrue(kafka.transactionCommitted());
    }

    @Test
    void aCallbackCanSendWhileTheProducerIsFlushed() throws Exception {
        SenderThreadProducer kafka = new SenderThreadProducer(false);
        Producer<String, String> producer = startTransaction(kafka);
        CompletableFuture<Future<RecordMetadata>> fromCallback = new CompletableFuture<>();
        producer.send(message("first"), (metadata, exception) -> fromCallback.complete(producer.send(message("second"))));

        producer.flush();
        producer.flush();

        assertNotNull(fromCallback.get().get());
        producer.commitTransaction();
        assertEquals(2, kafka.history().size());
    }

    @Test
    void abortCompletesPendingSends() {
        SenderThreadProducer kafka = new SenderThreadProducer(false);
        Producer<String, String> producer = startTransaction(kafka);
        Future<RecordMetadata> sent = producer.send(message("first"));

        producer.abortTransaction();

        assertTrue(sent.isDone());
        assertTrue(kafka.transactionAborted());
    }

    @Test
    void closeFailsPendingSends() {
        SenderThreadProducer kafka = new SenderThreadProducer(false);
        Producer<String, String> producer = startTransaction(kafka);
        CompletableFuture<Exception> callback = new CompletableFuture<>();
        Future<RecordMetadata> sent = producer.send(message("first"), (metadata, exception) -> callback.complete(exception));

        producer.close(Duration.ZERO);

        assertTrue(kafka.closed());
        assertTrue(sent.isDone());
        ExecutionException failure = assertThrows(ExecutionException.class, sent::get);
        assertSame(failure.getCause(), callback.join());
    }

    @Test
    void aCallbackCanCallTheProducerWhileItIsClosed() {
        SenderThreadProducer kafka = new SenderThreadProducer(false);
        Producer<String, String> producer = startTransaction(kafka);
        CompletableFuture<Object> fromCallback = new CompletableFuture<>();
        CompletableFuture<Exception> rejected = new CompletableFuture<>();
        producer.send(message("first"), (metadata, exception) -> {
            try {
                fromCallback.complete(producer.send(message("second"), (ignored, failure) -> rejected.complete(failure)));
            } catch (RuntimeException e) {
                fromCallback.complete(e);
            }
        });

        producer.close(Duration.ZERO);

        assertInstanceOf(IllegalStateException.class, fromCallback.join());
        assertFalse(rejected.isDone());
        assertTrue(kafka.closed());
    }

    @Test
    void aCallbackCanSendWhileTheProducerIsReplaced() throws Exception {
        SenderThreadProducer expired = new SenderThreadProducer(false);
        SenderThreadProducer replacement = new SenderThreadProducer(true);
        CountDownLatch replacing = new CountDownLatch(1);
        Deque<SenderThreadProducer> producers = new ArrayDeque<>(List.of(expired, replacement));
        Producer<String, String> producer = new RecoveringTransactionalProducer<>(() -> {
            SenderThreadProducer next = producers.removeFirst();
            if (next == replacement) {
                replacing.countDown();
            }
            return next;
        }, "tx");
        producer.beginTransaction();
        CompletableFuture<Future<RecordMetadata>> fromCallback = new CompletableFuture<>();
        producer.send(message("first"), (metadata, exception) -> {
            // Only now, because an earlier recovery would send this record again and run its callback on another thread
            expired.errorNext(new InvalidPidMappingException("expired"));
            await(replacing);
            fromCallback.complete(producer.send(message("third")));
        });
        producer.send(message("second"));

        expired.onSenderThread(expired::completeNext);

        assertNotNull(fromCallback.get().get());
        producer.commitTransaction();
        Awaitility.await().until(expired::closed);
        assertEquals(List.of("first", "second", "third"), replacement.history().stream().map(ProducerRecord::value).toList());
    }

    @Test
    void flushWaitsForTheSendsThatAreReplayed() throws Exception {
        SenderThreadProducer expired = new SenderThreadProducer(false) {
            @Override
            public void flush() {
                onSenderThread(() -> errorNext(new InvalidPidMappingException("expired")));
            }
        };
        SenderThreadProducer replacement = new SenderThreadProducer(false) {
            @Override
            public void initTransactions() {
                try {
                    Thread.sleep(300);
                } catch (InterruptedException e) {
                    throw new InterruptException(e);
                }
                super.initTransactions();
            }
        };
        Producer<String, String> producer = startTransaction(expired, replacement);
        AtomicBoolean notified = new AtomicBoolean();
        Future<RecordMetadata> sent = producer.send(message("first"), (metadata, exception) -> {
            try {
                Thread.sleep(300);
            } catch (InterruptedException e) {
                throw new InterruptException(e);
            }
            notified.set(true);
        });

        producer.flush();

        assertTrue(sent.isDone());
        assertTrue(notified.get());
        assertNotNull(sent.get());
        assertEquals(1, replacement.uncommittedRecords().size());
    }

    @Test
    void abortFailsTheSendsThatWaitForARecovery() {
        SenderThreadProducer expired = new SenderThreadProducer(false);
        Producer<String, String> producer = startTransaction(expired);
        CompletableFuture<Exception> callback = new CompletableFuture<>();
        CompletableFuture<Future<RecordMetadata>> other = new CompletableFuture<>();
        Future<RecordMetadata> first = producer.send(message("first"), (metadata, exception) -> {
            assertThrows(ExecutionException.class, () -> other.join().get());
            throw new IllegalStateException("from the callback");
        });
        Future<RecordMetadata> second = producer.send(message("second"), (metadata, exception) -> callback.complete(exception));

        other.complete(second);

        // The recovery needs the monitor
        synchronized (producer) {
            expired.onSenderThread(() -> {
                expired.errorNext(new InvalidPidMappingException("expired"));
                expired.errorNext(new InvalidPidMappingException("expired"));
            });
            producer.abortTransaction();
        }

        assertTrue(first.isDone());
        assertTrue(second.isDone());
        ExecutionException failure = assertThrows(ExecutionException.class, second::get);
        assertInstanceOf(TransactionAbortedException.class, failure.getCause());
        assertSame(failure.getCause(), callback.join());
    }

    @Test
    void aTransactionCannotBeUsedBeforeTheAbortHasEnded() {
        AtomicReference<Producer<String, String>> producer = new AtomicReference<>();
        CompletableFuture<Exception> rejected = new CompletableFuture<>();
        SenderThreadProducer kafka = new SenderThreadProducer(true) {
            @Override
            public void abortTransaction() {
                super.abortTransaction();
                onSenderThread(() -> {
                    assertThrows(IllegalStateException.class, () -> producer.get().abortTransaction());
                    assertThrows(IllegalStateException.class, () -> producer.get().commitTransaction());
                    assertThrows(IllegalStateException.class, () -> producer.get().sendOffsetsToTransaction(Map.of(), new ConsumerGroupMetadata("group")));
                    rejected.complete(assertThrows(IllegalStateException.class, () -> producer.get().beginTransaction()));
                });
            }
        };
        producer.set(startTransaction(kafka));

        producer.get().abortTransaction();

        assertTrue(rejected.isDone());
        assertFalse(kafka.transactionInFlight());
        producer.get().beginTransaction();
        assertTrue(kafka.transactionInFlight());
    }

    @Test
    void aCallbackCanFlushWhenTheSendFailsImmediately() {
        SenderThreadProducer kafka = new SenderThreadProducer(false);
        kafka.sendException = new KafkaException("send failed");
        Producer<String, String> producer = startTransaction(kafka);
        CompletableFuture<Exception> callback = new CompletableFuture<>();

        Future<RecordMetadata> sent = producer.send(message("first"), (metadata, exception) -> {
            producer.flush();
            callback.complete(exception);
        });

        assertSame(kafka.sendException, callback.join());
        assertTrue(sent.isDone());
    }

    @Test
    void aCallbackCanFlushAnEarlierSendWhoseCallbackUsesTheProducer() throws Exception {
        SenderThreadProducer kafka = new SenderThreadProducer(false);
        Producer<String, String> producer = startTransaction(kafka);
        CompletableFuture<Future<RecordMetadata>> fromCallback = new CompletableFuture<>();
        CompletableFuture<Void> flushed = new CompletableFuture<>();
        producer.send(message("first"), (metadata, exception) -> fromCallback.complete(producer.send(message("third"))));
        kafka.sendException = new KafkaException("send failed");

        producer.send(message("second"), (metadata, exception) -> {
            kafka.sendException = null;
            producer.flush();
            flushed.complete(null);
        });

        assertTrue(flushed.isDone());
        assertNotNull(fromCallback.get().get());
    }

    @Test
    void aCallbackThatFlushesWaitsForTheOtherSendsThatAreReplayed() throws Exception {
        SenderThreadProducer expired = new SenderThreadProducer(false) {
            @Override
            public void flush() {
                onSenderThread(() -> errorNext(new InvalidPidMappingException("expired")));
            }
        };
        SenderThreadProducer replacement = new SenderThreadProducer(true) {
            @Override
            public void initTransactions() {
                try {
                    Thread.sleep(300);
                } catch (InterruptedException e) {
                    throw new InterruptException(e);
                }
                super.initTransactions();
            }
        };
        Producer<String, String> producer = startTransaction(expired, replacement);
        Future<RecordMetadata> first = producer.send(message("first"));
        first.cancel(true);
        AtomicBoolean firstIsDone = new AtomicBoolean();
        expired.sendException = new KafkaException("send failed");

        producer.send(message("second"), (metadata, exception) -> {
            producer.flush();
            firstIsDone.set(first.isDone());
        });

        assertTrue(firstIsDone.get());
        assertNotNull(first.get());
    }

    @Test
    void aCallbackThatFlushesWaitsForASecondRecovery() throws Exception {
        SenderThreadProducer expired = new SenderThreadProducer(false);
        SenderThreadProducer expiredAgain = new RejectingProducer() {
            @Override
            public void flush() {
                onSenderThread(() -> errorNext(new InvalidPidMappingException("expired")));
            }
        };
        SenderThreadProducer replacement = new SenderThreadProducer(true) {
            @Override
            public void initTransactions() {
                try {
                    Thread.sleep(300);
                } catch (InterruptedException e) {
                    throw new InterruptException(e);
                }
                super.initTransactions();
            }
        };
        Producer<String, String> producer = startTransaction(expired, expiredAgain, replacement);
        CompletableFuture<Future<RecordMetadata>> other = new CompletableFuture<>();
        CompletableFuture<Boolean> otherIsDone = new CompletableFuture<>();
        producer.send(message("rejected"), (metadata, exception) -> {
            producer.flush();
            otherIsDone.complete(other.join().isDone());
        });
        other.complete(producer.send(message("other")));

        expired.onSenderThread(() -> expired.errorNext(new InvalidPidMappingException("expired")));

        assertTrue(otherIsDone.join());
        assertNotNull(other.join().get());
        assertTrue(replacement.transactionInFlight());
    }

    @Test
    void closeEndsTheFlushOfACallbackAfterARecovery() throws Exception {
        endsTheFlushOfACallbackAfterARecovery(Producer::close, KafkaException.class);
    }

    @Test
    void abortEndsTheFlushOfACallbackAfterARecovery() throws Exception {
        endsTheFlushOfACallbackAfterARecovery(Producer::abortTransaction, TransactionAbortedException.class);
    }

    private static void endsTheFlushOfACallbackAfterARecovery(Consumer<Producer<String, String>> operation, Class<? extends Exception> expected) throws Exception {
        // by the recovery and by the callback
        CountDownLatch flushes = new CountDownLatch(2);
        SenderThreadProducer expired = new SenderThreadProducer(false);
        SenderThreadProducer replacement = new RejectingProducer() {
            @Override
            public void flush() {
                // leaves the other send without a result
                flushes.countDown();
            }
        };
        Producer<String, String> producer = startTransaction(expired, replacement);
        CompletableFuture<Boolean> interrupted = new CompletableFuture<>();
        producer.send(message("rejected"), (metadata, exception) -> {
            producer.flush();
            interrupted.complete(Thread.currentThread().isInterrupted());
        });
        Future<RecordMetadata> other = producer.send(message("other"));
        expired.onSenderThread(() -> expired.errorNext(new InvalidPidMappingException("expired")));
        flushes.await();
        assertFalse(interrupted.isDone());

        operation.accept(producer);

        assertFalse(interrupted.join());
        ExecutionException failure = assertThrows(ExecutionException.class, other::get);
        assertInstanceOf(expected, failure.getCause());
    }

    @Test
    void commitWaitsForTheSendsOfCallbacks() throws Exception {
        CountDownLatch committing = new CountDownLatch(1);
        SenderThreadProducer kafka = new SenderThreadProducer(false) {
            @Override
            public void commitTransaction() {
                // the client waits for the callbacks of all sends
                flush();
                super.commitTransaction();
            }
        };
        Producer<String, String> producer = startTransaction(kafka);
        CompletableFuture<Map<?, ?>> metrics = new CompletableFuture<>();
        producer.send(message("first"), (metadata, exception) -> {
            producer.send(message("second"), (otherMetadata, otherException) -> metrics.complete(producer.metrics()));
            committing.countDown();
        });
        CompletableFuture<Void> committed = CompletableFuture.runAsync(producer::commitTransaction);

        kafka.onSenderThread(kafka::completeNext);
        committing.await();
        // enough for the commit to continue
        Thread.sleep(200);
        assertFalse(committed.isDone());
        kafka.onSenderThread(kafka::completeNext);

        committed.get();
        assertNotNull(metrics.get());
        assertEquals(2, kafka.history().size());
    }

    @Test
    void aCallbackCanCommitATransactionWhoseCallbackUsesTheProducer() {
        aCallbackCanUseANewTransactionWhoseCallbackUsesTheProducer(Producer::commitTransaction);
    }

    @Test
    void aCallbackCanSendOffsetsToATransactionWhoseCallbackUsesTheProducer() {
        aCallbackCanUseANewTransactionWhoseCallbackUsesTheProducer(producer ->
            producer.sendOffsetsToTransaction(Map.of(), new ConsumerGroupMetadata("group")));
    }

    private static void aCallbackCanUseANewTransactionWhoseCallbackUsesTheProducer(Consumer<Producer<String, String>> operation) {
        CountDownLatch clientCalled = new CountDownLatch(1);
        CompletableFuture<Void> senderEnded = new CompletableFuture<>();
        SenderThreadProducer kafka = new RejectingProducer() {
            @Override
            public void commitTransaction() {
                awaitSender();
                super.commitTransaction();
            }

            @Override
            public void sendOffsetsToTransaction(Map<TopicPartition, OffsetAndMetadata> offsets, ConsumerGroupMetadata groupMetadata) {
                awaitSender();
                super.sendOffsetsToTransaction(offsets, groupMetadata);
            }

            private void awaitSender() {
                clientCalled.countDown();
                senderEnded.join();
            }
        };
        Producer<String, String> producer = startTransaction(kafka);
        CompletableFuture<Map<?, ?>> metrics = new CompletableFuture<>();
        CompletableFuture<Void> ended = new CompletableFuture<>();

        producer.send(message("rejected"), (metadata, exception) -> {
            producer.abortTransaction();
            producer.beginTransaction();
            producer.send(message("second"), (otherMetadata, otherException) -> {
                await(clientCalled);
                metrics.complete(producer.metrics());
            });
            CompletableFuture.runAsync(() -> {
                kafka.onSenderThread(kafka::completeNext);
                senderEnded.complete(null);
            });
            operation.accept(producer);
            ended.complete(null);
        });

        assertTrue(ended.isDone());
        assertTrue(metrics.isDone());
    }

    @Test
    void aTransactionCannotBeUsedBeforeTheCommitHasEnded() {
        AtomicReference<Producer<String, String>> producer = new AtomicReference<>();
        AtomicBoolean rejected = new AtomicBoolean();
        SenderThreadProducer kafka = new SenderThreadProducer(true) {
            @Override
            public void commitTransaction() {
                assertThrows(IllegalStateException.class, () -> producer.get().abortTransaction());
                assertThrows(IllegalStateException.class, () -> producer.get().commitTransaction());
                assertThrows(IllegalStateException.class, () -> producer.get().sendOffsetsToTransaction(Map.of(), new ConsumerGroupMetadata("group")));
                assertThrows(IllegalStateException.class, () -> producer.get().beginTransaction());
                assertThrows(IllegalStateException.class, () -> producer.get().send(message("first")));
                rejected.set(true);
                super.commitTransaction();
            }
        };
        producer.set(startTransaction(kafka));

        producer.get().commitTransaction();

        assertTrue(rejected.get());
        assertTrue(kafka.transactionCommitted());
        producer.get().beginTransaction();
        assertTrue(kafka.transactionInFlight());
    }

    @Test
    void aRecoveryWaitsUntilTheOffsetsAreSent() throws Exception {
        AtomicReference<Producer<String, String>> producer = new AtomicReference<>();
        AtomicReference<Future<RecordMetadata>> sent = new AtomicReference<>();
        AtomicBoolean ended = new AtomicBoolean();
        AtomicBoolean replacedAfterTheEnd = new AtomicBoolean();
        SenderThreadProducer expired = new SenderThreadProducer(false) {
            @Override
            public void sendOffsetsToTransaction(Map<TopicPartition, OffsetAndMetadata> offsets, ConsumerGroupMetadata groupMetadata) {
                sent.set(producer.get().send(message("first")));
                onSenderThread(() -> errorNext(new InvalidPidMappingException("expired")));
                awaitQueuedRecoveries(producer.get());
                ended.set(true);
            }
        };
        SenderThreadProducer replacement = new SenderThreadProducer(true) {
            @Override
            public void initTransactions() {
                replacedAfterTheEnd.set(ended.get());
                super.initTransactions();
            }
        };
        producer.set(startTransaction(expired, replacement));

        producer.get().sendOffsetsToTransaction(offsets(1), new ConsumerGroupMetadata("group"));

        assertNotNull(sent.get().get());
        assertTrue(replacedAfterTheEnd.get());
        producer.get().commitTransaction();
        assertEquals(1, replacement.history().size());
        assertEquals(List.of(Map.of("group", offsets(1))), replacement.consumerGroupOffsetsHistory());
    }

    @Test
    void offsetsAreAddedAgainWhenALaterSendIsReplayed() throws Exception {
        SenderThreadProducer expired = new SenderThreadProducer(false);
        SenderThreadProducer replacement = new SenderThreadProducer(true);
        Producer<String, String> producer = startTransaction(expired, replacement);
        Map<TopicPartition, OffsetAndMetadata> offsets = new HashMap<>(offsets(1));
        producer.sendOffsetsToTransaction(offsets, new ConsumerGroupMetadata("group"));
        offsets.clear();
        Future<RecordMetadata> sent = producer.send(message("first"));

        expired.onSenderThread(() -> expired.errorNext(new InvalidPidMappingException("expired")));
        assertNotNull(sent.get());
        producer.sendOffsetsToTransaction(offsets(2), new ConsumerGroupMetadata("other"));
        producer.commitTransaction();

        assertEquals(List.of(Map.of("group", offsets(1), "other", offsets(2))), replacement.consumerGroupOffsetsHistory());
    }

    @Test
    void offsetsAreAddedAgainWhenTheCommitExpires() {
        SenderThreadProducer expired = new SenderThreadProducer(true);
        expired.commitTransactionException = new InvalidPidMappingException("expired");
        SenderThreadProducer expiredAgain = new SenderThreadProducer(true);
        expiredAgain.commitTransactionException = new InvalidPidMappingException("expired");
        SenderThreadProducer replacement = new SenderThreadProducer(true);
        Producer<String, String> producer = startTransaction(expired, expiredAgain, replacement);
        producer.send(message("first"));
        producer.sendOffsetsToTransaction(offsets(1), new ConsumerGroupMetadata("group"));

        // the commit recovers once
        assertThrows(InvalidPidMappingException.class, producer::commitTransaction);
        assertTrue(expiredAgain.sentOffsets());
        producer.commitTransaction();

        assertEquals(1, replacement.history().size());
        assertEquals(List.of(Map.of("group", offsets(1))), replacement.consumerGroupOffsetsHistory());
    }

    @Test
    void theOffsetsOfTheCallAreSentIfACallbackChangesThem() throws Exception {
        SenderThreadProducer kafka = new SenderThreadProducer(false);
        Producer<String, String> producer = startTransaction(kafka);
        sendOffsetsThatACallbackChanges(producer, kafka);

        producer.commitTransaction();

        assertEquals(List.of(Map.of("group", offsets(1))), kafka.consumerGroupOffsetsHistory());
    }

    @Test
    void theOffsetsOfTheCallAreAddedAgainIfACallbackChangesThem() throws Exception {
        SenderThreadProducer expired = new SenderThreadProducer(false);
        expired.commitTransactionException = new InvalidPidMappingException("expired");
        SenderThreadProducer replacement = new SenderThreadProducer(true);
        Producer<String, String> producer = startTransaction(expired, replacement);
        sendOffsetsThatACallbackChanges(producer, expired);

        producer.commitTransaction();

        assertEquals(List.of(Map.of("group", offsets(1))), replacement.consumerGroupOffsetsHistory());
    }

    private static void sendOffsetsThatACallbackChanges(Producer<String, String> producer, SenderThreadProducer kafka) throws Exception {
        Map<TopicPartition, OffsetAndMetadata> offsets = new HashMap<>(offsets(1));
        CompletableFuture<Void> added = new CompletableFuture<>();
        producer.send(message("first"), (metadata, exception) -> {
            startAndAwaitWaiting(() -> producer.sendOffsetsToTransaction(offsets, new ConsumerGroupMetadata("group")), added);
            offsets.putAll(offsets(2));
        });
        kafka.onSenderThread(kafka::completeNext);
        added.get();
    }

    @Test
    void theCommitFailsIfTheOffsetsCannotBeAddedAgain() {
        CommitFailedException failure = new CommitFailedException("rebalanced");
        SenderThreadProducer expired = new SenderThreadProducer(true);
        expired.commitTransactionException = new InvalidPidMappingException("expired");
        SenderThreadProducer replacement = new SenderThreadProducer(true);
        replacement.sendOffsetsToTransactionException = failure;
        Producer<String, String> producer = startTransaction(expired, replacement);
        producer.sendOffsetsToTransaction(offsets(1), new ConsumerGroupMetadata("group"));

        assertSame(failure, assertThrows(CommitFailedException.class, producer::commitTransaction));

        assertFalse(replacement.transactionCommitted());
        producer.abortTransaction();
        assertTrue(replacement.transactionAborted());
    }

    @Test
    void theCommitFailsIfASuccessfulRecordCannotBeSentAgain() throws Exception {
        SenderThreadProducer expired = new SenderThreadProducer(true);
        expired.commitTransactionException = new InvalidPidMappingException("expired");
        SenderThreadProducer replacement = new RejectingProducer();
        Producer<String, String> producer = startTransaction(expired, replacement);
        Future<RecordMetadata> sent = producer.send(message("rejected"));
        producer.sendOffsetsToTransaction(offsets(1), new ConsumerGroupMetadata("group"));
        assertNotNull(sent.get());

        KafkaException failure = assertThrows(KafkaException.class, producer::commitTransaction);

        assertEquals("send failed", failure.getCause().getMessage());
        assertThrows(KafkaException.class, producer::commitTransaction);
        assertFalse(replacement.transactionCommitted());
        producer.abortTransaction();
        producer.beginTransaction();
        producer.commitTransaction();
        assertTrue(replacement.transactionCommitted());
        assertEquals(List.of(), replacement.consumerGroupOffsetsHistory());
    }

    @Test
    void aTransactionDoesNotGetTheOffsetsOfThePreviousOne() {
        SenderThreadProducer expired = new SenderThreadProducer(true);
        SenderThreadProducer replacement = new SenderThreadProducer(true);
        Producer<String, String> producer = startTransaction(expired, replacement);
        producer.sendOffsetsToTransaction(offsets(1), new ConsumerGroupMetadata("group"));
        producer.commitTransaction();
        producer.beginTransaction();
        producer.sendOffsetsToTransaction(offsets(2), new ConsumerGroupMetadata("aborted"));
        producer.abortTransaction();
        producer.beginTransaction();
        producer.send(message("first"));
        expired.commitTransactionException = new InvalidPidMappingException("expired");

        producer.commitTransaction();

        assertEquals(1, replacement.history().size());
        assertEquals(List.of(), replacement.consumerGroupOffsetsHistory());
    }

    private static Map<TopicPartition, OffsetAndMetadata> offsets(long offset) {
        return Map.of(new TopicPartition("consumed", 0), new OffsetAndMetadata(offset));
    }

    /**
     * The recoveries run on a single thread, so those that are already queued have ended when another task runs.
     */
    private static void awaitQueuedRecoveries(Producer<String, String> producer) {
        try {
            Field field = RecoveringTransactionalProducer.class.getDeclaredField("recoveryExecutor");
            field.setAccessible(true);
            ((ExecutorService) field.get(producer)).submit(() -> { }).get();
        } catch (ReflectiveOperationException | InterruptedException | ExecutionException e) {
            throw new AssertionError(e);
        }
    }

    @Test
    void aFailedRecoveryCompletesTheSendsDuringTheCall() {
        AtomicReference<Producer<String, String>> producer = new AtomicReference<>();
        AtomicReference<Future<RecordMetadata>> sent = new AtomicReference<>();
        CompletableFuture<Exception> callback = new CompletableFuture<>();
        KafkaException failure = new KafkaException("init failed");
        SenderThreadProducer expired = new SenderThreadProducer(false) {
            @Override
            public void sendOffsetsToTransaction(Map<TopicPartition, OffsetAndMetadata> offsets, ConsumerGroupMetadata groupMetadata) {
                sent.set(producer.get().send(message("first"), (metadata, exception) -> callback.complete(exception)));
                throw new InvalidPidMappingException("expired");
            }
        };
        SenderThreadProducer replacement = new SenderThreadProducer(true) {
            @Override
            public void initTransactions() {
                throw failure;
            }
        };
        producer.set(startTransaction(expired, replacement));

        assertSame(failure, assertThrows(KafkaException.class, () ->
            producer.get().sendOffsetsToTransaction(Map.of(), new ConsumerGroupMetadata("group"))));

        assertSame(failure, assertThrows(ExecutionException.class, sent.get()::get).getCause());
        assertSame(failure, callback.join());
        Awaitility.await().until(expired::closed);
    }

    @Test
    void closeEndsACommitWithoutReplacingTheProducer() throws Exception {
        CountDownLatch committing = new CountDownLatch(1);
        CountDownLatch closed = new CountDownLatch(1);
        KafkaException failure = new KafkaException("closed", new InvalidPidMappingException("expired"));
        SenderThreadProducer kafka = new SenderThreadProducer(true) {
            @Override
            public void commitTransaction() {
                committing.countDown();
                await(closed);
                throw failure;
            }

            @Override
            public void close(Duration timeout) {
                super.close(timeout);
                closed.countDown();
            }
        };
        Producer<String, String> producer = startTransaction(kafka);
        CompletableFuture<Void> committed = CompletableFuture.runAsync(producer::commitTransaction);
        committing.await();

        producer.close();

        assertSame(failure, assertThrows(ExecutionException.class, committed::get).getCause());
    }

    /**
     * Runs the operation on another thread, and returns once it waits. Called by the callback of the only send: its
     * future is done, so the operation can only wait for the callback.
     */
    private static void startAndAwaitWaiting(Runnable operation, CompletableFuture<Void> ended) {
        Thread thread = new Thread(() -> {
            try {
                operation.run();
                ended.complete(null);
            } catch (Throwable e) {
                ended.completeExceptionally(e);
            }
        }, "transaction");
        thread.setDaemon(true);
        thread.start();
        Awaitility.await().until(() -> thread.getState() == Thread.State.WAITING);
    }

    private static void await(CountDownLatch latch) {
        try {
            latch.await();
        } catch (InterruptedException e) {
            throw new InterruptException(e);
        }
    }

    @Test
    void commitReportsTheFailedSendsOfCallbacks() throws Exception {
        SenderThreadProducer kafka = new RejectingProducer();
        Producer<String, String> producer = startTransaction(kafka);
        CompletableFuture<Void> committed = new CompletableFuture<>();
        producer.send(message("first"), (metadata, exception) -> {
            startAndAwaitWaiting(producer::commitTransaction, committed);
            producer.send(message("rejected"));
        });

        kafka.onSenderThread(kafka::completeNext);

        ExecutionException failure = assertThrows(ExecutionException.class, committed::get);
        assertEquals("send failed", failure.getCause().getMessage());
        assertFalse(kafka.transactionCommitted());
    }

    @Test
    void aCallbackCanWaitForASendThatNeedsASecondRecovery() throws Exception {
        SenderThreadProducer expired = new SenderThreadProducer(false);
        SenderThreadProducer expiredAgain = new SenderThreadProducer(false) {
            @Override
            public void flush() {
                onSenderThread(() -> {
                    errorNext(new InvalidPidMappingException("expired"));
                    completeNext();
                });
            }
        };
        SenderThreadProducer replacement = new SenderThreadProducer(true);
        Producer<String, String> producer = startTransaction(expired, expiredAgain, replacement);
        Future<RecordMetadata> first = producer.send(message("first"));
        CompletableFuture<RecordMetadata> fromCallback = new CompletableFuture<>();
        producer.send(message("second"), (metadata, exception) -> {
            try {
                fromCallback.complete(first.get());
            } catch (InterruptedException | ExecutionException e) {
                fromCallback.completeExceptionally(e);
            }
        });

        expired.onSenderThread(() -> expired.errorNext(new InvalidPidMappingException("expired")));

        assertNotNull(fromCallback.get());
    }

    @Test
    void commitDoesNotApplyToAnotherTransaction() {
        SenderThreadProducer kafka = new SenderThreadProducer(false);
        Producer<String, String> producer = startTransaction(kafka);
        CompletableFuture<Void> committed = new CompletableFuture<>();
        producer.send(message("first"), (metadata, exception) -> {
            startAndAwaitWaiting(producer::commitTransaction, committed);
            producer.abortTransaction();
            producer.beginTransaction();
        });

        kafka.onSenderThread(kafka::completeNext);

        ExecutionException failure = assertThrows(ExecutionException.class, committed::get);
        assertInstanceOf(IllegalStateException.class, failure.getCause());
        assertTrue(kafka.transactionInFlight());
        assertFalse(kafka.transactionCommitted());
    }

    @Test
    void abortCompletesTheSendsThatACallbackWaitsFor() {
        completesTheSendsThatACallbackWaitsFor(Producer::abortTransaction, TransactionAbortedException.class);
    }

    @Test
    void closeCompletesTheSendsThatACallbackWaitsFor() {
        completesTheSendsThatACallbackWaitsFor(Producer::close, KafkaException.class);
    }

    private static void completesTheSendsThatACallbackWaitsFor(Consumer<Producer<String, String>> operation, Class<? extends Exception> expected) {
        SenderThreadProducer expired = new SenderThreadProducer(false);
        Producer<String, String> producer = startTransaction(expired);
        List<String> callbacks = new CopyOnWriteArrayList<>();
        CompletableFuture<Throwable> fromCallback = new CompletableFuture<>();
        Future<RecordMetadata> first = producer.send(message("first"), (metadata, exception) -> callbacks.add("first"));
        producer.send(message("second"), (metadata, exception) -> {
            callbacks.add("second");
            fromCallback.complete(assertThrows(ExecutionException.class, first::get).getCause());
        });

        // The recovery needs the monitor
        synchronized (producer) {
            expired.onSenderThread(() -> expired.errorNext(new InvalidPidMappingException("expired")));
            operation.accept(producer);
        }

        assertInstanceOf(expected, fromCallback.join());
        assertEquals(List.of("first", "second"), callbacks);
    }

    @Test
    void abortCompletesTheLaterSendsThatACallbackWaitsFor() throws Exception {
        completesTheLaterSendsThatACallbackWaitsFor(Producer::abortTransaction);
    }

    @Test
    void closeCompletesTheLaterSendsThatACallbackWaitsFor() throws Exception {
        completesTheLaterSendsThatACallbackWaitsFor(Producer::close);
    }

    private static void completesTheLaterSendsThatACallbackWaitsFor(Consumer<Producer<String, String>> operation) throws Exception {
        SenderThreadProducer expired = new SenderThreadProducer(false);
        Producer<String, String> producer = startTransaction(expired);
        CompletableFuture<Future<RecordMetadata>> second = new CompletableFuture<>();
        CompletableFuture<Void> waited = new CompletableFuture<>();
        producer.send(message("first"), (metadata, exception) -> {
            try {
                second.join().get();
                waited.complete(null);
            } catch (ExecutionException e) {
                // also a result
                waited.complete(null);
            } catch (InterruptedException e) {
                waited.completeExceptionally(e);
            }
        });
        second.complete(producer.send(message("second")));

        // The recovery needs the monitor
        synchronized (producer) {
            expired.onSenderThread(() -> expired.errorNext(new InvalidPidMappingException("expired")));
            operation.accept(producer);
        }

        waited.get();
    }

    @Test
    void aSendCannotBeCancelled() throws Exception {
        SenderThreadProducer expired = new SenderThreadProducer(false);
        SenderThreadProducer replacement = new SenderThreadProducer(true);
        Producer<String, String> producer = startTransaction(expired, replacement);
        Future<RecordMetadata> sent = producer.send(message("first"));

        assertFalse(sent.cancel(true));
        expired.onSenderThread(() -> expired.errorNext(new InvalidPidMappingException("expired")));
        producer.sendOffsetsToTransaction(Map.of(), new ConsumerGroupMetadata("group"));
        producer.commitTransaction();

        assertFalse(sent.isCancelled());
        assertNotNull(sent.get());
        assertEquals(1, replacement.history().size());
    }

    @Test
    void aCallbackCanSendWhileTheTransactionIsReplayed() throws Exception {
        SenderThreadProducer expired = new SenderThreadProducer(false);
        SenderThreadProducer replacement = new SenderThreadProducer(true) {
            @Override
            public synchronized Future<RecordMetadata> send(ProducerRecord<String, String> record, Callback callback) {
                if (record.value().equals("first")) {
                    throw new KafkaException("send failed");
                }
                return super.send(record, callback);
            }
        };
        Producer<String, String> producer = startTransaction(expired, replacement);
        CompletableFuture<Future<RecordMetadata>> fromCallback = new CompletableFuture<>();
        producer.send(message("first"), (metadata, exception) -> fromCallback.complete(producer.send(message("third"))));
        Future<RecordMetadata> second = producer.send(message("second"));

        expired.onSenderThread(() -> expired.errorNext(new InvalidPidMappingException("expired")));

        assertNotNull(second.get());
        assertNotNull(fromCallback.get().get());
        assertEquals(List.of("second", "third"), replacement.uncommittedRecords().stream().map(ProducerRecord::value).toList());
    }

    @Test
    void aCallbackCanAbortTheTransactionThatIsReplayed() {
        SenderThreadProducer expired = new SenderThreadProducer(false);
        SenderThreadProducer replacement = new SenderThreadProducer(false) {
            @Override
            public synchronized Future<RecordMetadata> send(ProducerRecord<String, String> record, Callback callback) {
                if (record.value().equals("rejected")) {
                    throw new KafkaException("send failed");
                }
                return super.send(record, callback);
            }

            @Override
            public void flush() {
                // the abort leaves the other sends without a result
            }
        };
        Producer<String, String> producer = startTransaction(expired, replacement);
        CompletableFuture<Exception> callback = new CompletableFuture<>();
        CompletableFuture<Future<RecordMetadata>> fromCallback = new CompletableFuture<>();
        Future<RecordMetadata> accepted = producer.send(message("accepted"), (metadata, exception) -> {
            throw new IllegalStateException("from the callback");
        });
        producer.send(message("rejected"), (metadata, exception) -> {
            fromCallback.complete(producer.send(message("new")));
            producer.abortTransaction();
        });
        Future<RecordMetadata> last = producer.send(message("last"), (metadata, exception) -> callback.complete(exception));

        expired.onSenderThread(() -> expired.errorNext(new InvalidPidMappingException("expired")));

        assertInstanceOf(TransactionAbortedException.class, callback.join());
        for (Future<RecordMetadata> send : List.of(accepted, last, fromCallback.join())) {
            ExecutionException failure = assertThrows(ExecutionException.class, send::get);
            assertInstanceOf(TransactionAbortedException.class, failure.getCause());
        }
    }

    @Test
    void aCallbackCanCallTheProducerWhileTheTransactionIsAborted() {
        SenderThreadProducer kafka = new SenderThreadProducer(false);
        Producer<String, String> producer = startTransaction(kafka);
        CompletableFuture<Map<?, ?>> metrics = new CompletableFuture<>();
        CompletableFuture<Exception> rejected = new CompletableFuture<>();
        producer.send(message("first"), (metadata, exception) -> {
            metrics.complete(producer.metrics());
            rejected.complete(assertThrows(IllegalStateException.class, () -> producer.send(message("second"))));
        });

        producer.abortTransaction();

        assertNotNull(metrics.join());
        assertNotNull(rejected.join());
        assertTrue(kafka.transactionAborted());
    }

    @Test
    void aRecordIsNotSentOutsideOfItsTransaction() {
        AtomicReference<Producer<String, String>> producer = new AtomicReference<>();
        List<String> sent = new CopyOnWriteArrayList<>();
        SenderThreadProducer kafka = new SenderThreadProducer(true) {
            @Override
            public Future<RecordMetadata> send(ProducerRecord<String, String> record, Callback callback) {
                // The Kafka client keeps the record, even if it then fails because of the state of the transaction
                sent.add(record.value());
                return super.send(record, callback);
            }

            @Override
            public void abortTransaction() {
                super.abortTransaction();
                // After the client has dropped the pending records
                assertThrows(IllegalStateException.class, () -> producer.get().send(message("during the abort")));
            }
        };
        producer.set(startTransaction(kafka));
        producer.get().send(message("first"));

        producer.get().abortTransaction();
        assertThrows(IllegalStateException.class, () -> producer.get().send(message("after the abort")));
        producer.get().beginTransaction();
        producer.get().send(message("second"));
        producer.get().commitTransaction();
        assertThrows(IllegalStateException.class, () -> producer.get().send(message("after the commit")));

        assertEquals(List.of("first", "second"), sent);
    }

    @Test
    void aDelayedCallbackCannotUseALaterTransaction() throws Exception {
        SenderThreadProducer expired = new SenderThreadProducer(false);
        SenderThreadProducer replacement = new RejectingProducer();
        Producer<String, String> producer = startTransaction(expired, replacement);
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch otherTransaction = new CountDownLatch(1);
        CompletableFuture<Void> rejected = new CompletableFuture<>();
        producer.send(message("rejected"), (metadata, exception) -> {
            started.countDown();
            await(otherTransaction);
        });
        producer.send(message("rejected"), (metadata, exception) -> {
            try {
                assertThrows(IllegalStateException.class, () -> producer.send(message("late")));
                assertThrows(IllegalStateException.class, () -> producer.sendOffsetsToTransaction(offsets(1), new ConsumerGroupMetadata("group")));
                assertThrows(IllegalStateException.class, producer::commitTransaction);
                assertThrows(IllegalStateException.class, producer::abortTransaction);
                rejected.complete(null);
            } catch (Throwable e) {
                rejected.completeExceptionally(e);
            }
        });
        expired.onSenderThread(() -> expired.errorNext(new InvalidPidMappingException("expired")));
        started.await();

        producer.abortTransaction();
        producer.beginTransaction();
        otherTransaction.countDown();

        rejected.get();
        assertTrue(replacement.transactionInFlight());
        Future<RecordMetadata> sent = producer.send(message("second"));
        replacement.onSenderThread(replacement::completeNext);
        assertNotNull(sent.get());
        producer.commitTransaction();
        assertEquals(List.of("second"), replacement.history().stream().map(ProducerRecord::value).toList());
        assertEquals(List.of(), replacement.consumerGroupOffsetsHistory());
    }

    @Test
    void aTransactionDoesNotWaitForTheCallbacksOfThePreviousOne() throws Exception {
        SenderThreadProducer expired = new SenderThreadProducer(false);
        SenderThreadProducer replacement = new RejectingProducer();
        Producer<String, String> producer = startTransaction(expired, replacement);
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch committed = new CountDownLatch(1);
        List<String> callbacks = new CopyOnWriteArrayList<>();
        CompletableFuture<Void> ended = new CompletableFuture<>();
        producer.send(message("rejected"), (metadata, exception) -> {
            started.countDown();
            await(committed);
            callbacks.add("first");
        });
        producer.send(message("rejected"), (metadata, exception) -> {
            callbacks.add("second");
            ended.complete(null);
        });
        expired.onSenderThread(() -> expired.errorNext(new InvalidPidMappingException("expired")));
        started.await();
        producer.abortTransaction();
        producer.beginTransaction();

        producer.send(message("other"), (metadata, exception) -> callbacks.add("other"));
        replacement.onSenderThread(replacement::completeNext);
        producer.flush();
        producer.commitTransaction();
        committed.countDown();

        ended.get();
        assertEquals(List.of("other", "first", "second"), callbacks);
        assertTrue(replacement.transactionCommitted());
    }

    @Test
    void aCommitThatHasStartedAcceptsOnlyTheSendsOfItsCallbacks() throws Exception {
        SenderThreadProducer kafka = new SenderThreadProducer(false);
        Producer<String, String> producer = startTransaction(kafka);
        CompletableFuture<Future<RecordMetadata>> fromCallback = new CompletableFuture<>();
        producer.send(message("first"), (metadata, exception) -> fromCallback.complete(producer.send(message("second"))));
        CompletableFuture<Void> committed = new CompletableFuture<>();
        startAndAwaitWaiting(producer::commitTransaction, committed);

        assertThrows(IllegalStateException.class, () -> producer.send(message("late")));
        kafka.onSenderThread(kafka::completeNext);
        assertThrows(IllegalStateException.class, () -> producer.send(message("late")));
        assertFalse(committed.isDone());
        kafka.onSenderThread(kafka::completeNext);

        committed.get();
        assertNotNull(fromCallback.get().get());
        assertEquals(List.of("first", "second"), kafka.history().stream().map(ProducerRecord::value).toList());
    }

    @Test
    void aTransactionAcceptsSendsAfterAFailedCommit() throws Exception {
        SenderThreadProducer kafka = new RejectingProducer();
        Producer<String, String> producer = startTransaction(kafka);
        producer.send(message("rejected"));
        assertThrows(KafkaException.class, producer::commitTransaction);
        assertNotNull(producer.send(message("same transaction")));

        producer.abortTransaction();
        producer.beginTransaction();
        Future<RecordMetadata> sent = producer.send(message("next transaction"));
        kafka.onSenderThread(kafka::completeNext);
        assertNotNull(sent.get());
        producer.commitTransaction();

        assertEquals(List.of("next transaction"), kafka.history().stream().map(ProducerRecord::value).toList());
    }

    @Test
    void offsetsDoNotWaitForLaterSends() throws Exception {
        SenderThreadProducer kafka = new SenderThreadProducer(false);
        Producer<String, String> producer = startTransaction(kafka);
        producer.send(message("first"));
        CompletableFuture<Void> added = new CompletableFuture<>();
        startAndAwaitWaiting(() -> producer.sendOffsetsToTransaction(offsets(1), new ConsumerGroupMetadata("group")), added);
        Future<RecordMetadata> later = producer.send(message("later"));

        kafka.onSenderThread(kafka::completeNext);

        added.get();
        assertFalse(later.isDone());
        kafka.onSenderThread(kafka::completeNext);
        producer.commitTransaction();
        assertEquals(2, kafka.history().size());
        assertEquals(List.of(Map.of("group", offsets(1))), kafka.consumerGroupOffsetsHistory());
    }

    @Test
    void aFailedRecoveryDoesNotSendTheRecordsLater() {
        for (KafkaException failure : RECOVERY_FAILURES) {
            aFailedRecoveryDoesNotSendTheRecordsLater(failure);
        }
    }

    private static void aFailedRecoveryDoesNotSendTheRecordsLater(KafkaException failure) {
        AtomicReference<Producer<String, String>> producer = new AtomicReference<>();
        AtomicInteger callbacks = new AtomicInteger();
        SenderThreadProducer expired = new SenderThreadProducer(false) {
            @Override
            public void sendOffsetsToTransaction(Map<TopicPartition, OffsetAndMetadata> offsets, ConsumerGroupMetadata groupMetadata) {
                producer.get().send(message("first"), (metadata, exception) -> callbacks.incrementAndGet());
                onSenderThread(() -> errorNext(new InvalidPidMappingException("expired")));
                awaitQueuedRecoveries(producer.get());
                throw new InvalidPidMappingException("expired");
            }
        };
        SenderThreadProducer replacement = new SenderThreadProducer(true) {
            @Override
            public void initTransactions() {
                throw failure;
            }
        };
        SenderThreadProducer third = new SenderThreadProducer(true);
        producer.set(startTransaction(expired, replacement, third));

        assertSame(failure, assertThrows(KafkaException.class, () ->
            producer.get().sendOffsetsToTransaction(offsets(1), new ConsumerGroupMetadata("group"))));

        awaitQueuedRecoveries(producer.get());
        assertFalse(third.transactionInitialized());
        assertEquals(List.of(), third.uncommittedRecords());
        Awaitility.await().until(() -> callbacks.get() == 1);
        assertThrows(KafkaException.class, producer.get()::commitTransaction);
        assertFalse(third.transactionInitialized());
    }

    @Test
    void aFailedRecoveryFailsTheCommitAlthoughAllRecordsHadSucceeded() {
        for (KafkaException failure : RECOVERY_FAILURES) {
            aFailedRecoveryFailsTheCommitAlthoughAllRecordsHadSucceeded(failure);
        }
    }

    private static void aFailedRecoveryFailsTheCommitAlthoughAllRecordsHadSucceeded(KafkaException failure) {
        SenderThreadProducer expired = new SenderThreadProducer(true);
        expired.commitTransactionException = new InvalidPidMappingException("expired");
        SenderThreadProducer replacement = new SenderThreadProducer(true) {
            @Override
            public void initTransactions() {
                throw failure;
            }
        };
        SenderThreadProducer third = new SenderThreadProducer(true);
        Producer<String, String> producer = startTransaction(expired, replacement, third);
        producer.send(message("first"));

        assertSame(failure, assertThrows(KafkaException.class, producer::commitTransaction));

        assertSame(failure, assertThrows(KafkaException.class, producer::commitTransaction).getCause());
        assertFalse(third.transactionInitialized());
    }

    @Test
    void aTransactionAcceptsNoSendsAfterAFailedRecovery() {
        KafkaException failure = new InvalidPidMappingException("expired again");
        SenderThreadProducer expired = new SenderThreadProducer(true);
        expired.commitTransactionException = new InvalidPidMappingException("expired");
        SenderThreadProducer replacement = new SenderThreadProducer(true) {
            @Override
            public void initTransactions() {
                throw failure;
            }

            @Override
            public synchronized Future<RecordMetadata> send(ProducerRecord<String, String> record, Callback callback) {
                // as the Kafka client does after a fatal error
                throw new KafkaException("Cannot perform send", failure);
            }

            @Override
            public void abortTransaction() {
                // nothing to abort
            }
        };
        SenderThreadProducer third = new SenderThreadProducer(true);
        Producer<String, String> producer = startTransaction(expired, replacement, third);
        producer.send(message("first"));
        assertThrows(KafkaException.class, producer::commitTransaction);

        assertSame(failure, assertThrows(KafkaException.class, () -> producer.send(message("second"))).getCause());

        assertFalse(third.transactionInitialized());
        producer.abortTransaction();
        assertThrows(IllegalStateException.class, () -> producer.send(message("third")));
    }

    @Test
    void aFailedRecoveryInTheBackgroundFailsTheCommit() throws Exception {
        for (KafkaException failure : RECOVERY_FAILURES) {
            aFailedRecoveryInTheBackgroundFailsTheCommit(failure);
        }
    }

    private static void aFailedRecoveryInTheBackgroundFailsTheCommit(KafkaException failure) throws Exception {
        SenderThreadProducer expired = new SenderThreadProducer(false);
        SenderThreadProducer replacement = new SenderThreadProducer(true) {
            @Override
            public void initTransactions() {
                throw failure;
            }

            @Override
            public void commitTransaction() {
                // as the Kafka client does after a fatal error
                throw new KafkaException("Cannot execute transactional method", failure);
            }
        };
        SenderThreadProducer third = new SenderThreadProducer(true);
        Producer<String, String> producer = startTransaction(expired, replacement, third);
        Future<RecordMetadata> succeeded = producer.send(message("first"));
        expired.onSenderThread(expired::completeNext);
        assertNotNull(succeeded.get());
        Future<RecordMetadata> sent = producer.send(message("second"));
        expired.onSenderThread(() -> expired.errorNext(new InvalidPidMappingException("expired")));
        assertSame(failure, assertThrows(ExecutionException.class, sent::get).getCause());
        awaitQueuedRecoveries(producer);

        assertSame(failure, assertThrows(KafkaException.class, producer::commitTransaction).getCause());

        assertFalse(third.transactionInitialized());
    }

    @Test
    void theCallbacksOfAReplayKeepTheirOrder() throws Exception {
        SenderThreadProducer expired = new SenderThreadProducer(false);
        SenderThreadProducer replacement = new RejectingProducer() {
            @Override
            public Future<RecordMetadata> send(ProducerRecord<String, String> record, Callback callback) {
                Future<RecordMetadata> sent = super.send(record, callback);
                // Before the replay has ended
                onSenderThread(this::completeNext);
                return sent;
            }
        };
        Producer<String, String> producer = startTransaction(expired, replacement);
        List<String> callbacks = new CopyOnWriteArrayList<>();
        CountDownLatch replayed = new CountDownLatch(1);
        CountDownLatch flushed = new CountDownLatch(1);
        AtomicReference<Thread> thread = new AtomicReference<>();
        producer.send(message("rejected"), (metadata, exception) -> {
            thread.set(Thread.currentThread());
            replayed.countDown();
            await(flushed);
            callbacks.add("rejected");
        });
        Future<RecordMetadata> second = producer.send(message("second"), (metadata, exception) -> callbacks.add("second"));
        expired.onSenderThread(() -> expired.errorNext(new InvalidPidMappingException("expired")));
        replayed.await();

        // The callback that has to wait does not block the sender thread, and the result is available
        assertNotNull(second.get());
        Future<RecordMetadata> third = producer.send(message("third"), (metadata, exception) -> callbacks.add("third"));
        assertNotNull(third.get());
        assertEquals(List.of(), callbacks);
        // The Kafka client does not allow a flush there
        assertNotSame(replacement.sender, thread.get());
        flushed.countDown();
        producer.flush();

        assertEquals(List.of("rejected", "second", "third"), callbacks);
    }

    @Test
    void replayResendsTheRecordsThatWerePendingInTheReplacedProducer() throws Exception {
        SenderThreadProducer expired = new SenderThreadProducer(false);
        SenderThreadProducer replacement = new SenderThreadProducer(true);
        Producer<String, String> producer = startTransaction(expired, replacement);
        CompletableFuture<Exception> callback = new CompletableFuture<>();
        Future<RecordMetadata> first = producer.send(message("first"));
        Future<RecordMetadata> second = producer.send(message("second"), (metadata, exception) -> callback.complete(exception));

        expired.onSenderThread(() -> expired.errorNext(new InvalidPidMappingException("expired")));

        assertNotNull(first.get());
        assertNotNull(second.get());
        assertNull(callback.get());
        producer.commitTransaction();
        Awaitility.await().until(expired::closed);
        assertEquals(List.of("first", "second"), replacement.history().stream().map(ProducerRecord::value).toList());
    }

    private static Producer<String, String> startTransaction(SenderThreadProducer... producers) {
        Deque<SenderThreadProducer> deque = new ArrayDeque<>(List.of(producers));
        Producer<String, String> producer = new RecoveringTransactionalProducer<>(deque::removeFirst, "tx");
        producer.initTransactions();
        producer.beginTransaction();
        return producer;
    }

    private static ProducerRecord<String, String> message(String value) {
        return new ProducerRecord<>("topic", value);
    }

    /**
     * Rejects one of the records immediately, and leaves the others pending.
     */
    private static class RejectingProducer extends SenderThreadProducer {
        RejectingProducer() {
            super(false);
        }

        @Override
        public Future<RecordMetadata> send(ProducerRecord<String, String> record, Callback callback) {
            if (record.value().equals("rejected")) {
                throw new KafkaException("send failed");
            }
            return super.send(record, callback);
        }
    }

    /**
     * Completes the records on another thread and waits for it, as the Kafka client does.
     */
    private static class SenderThreadProducer extends MockProducer<String, String> {
        private volatile @Nullable Thread sender;

        SenderThreadProducer(boolean autoComplete) {
            super(autoComplete, null, new StringSerializer(), new StringSerializer());
        }

        @Override
        public void flush() {
            onSenderThread(super::flush);
        }

        @Override
        public void abortTransaction() {
            onSenderThread(super::abortTransaction);
        }

        @Override
        public void close(Duration timeout) {
            onSenderThread(() -> {
                boolean pending = true;
                while (pending) {
                    pending = errorNext(new KafkaException("closed"));
                }
                super.close(timeout);
            });
        }

        void onSenderThread(Runnable work) {
            if (Thread.currentThread() == sender) {
                work.run();
                return;
            }
            CompletableFuture<Void> result = new CompletableFuture<>();
            Thread thread = new Thread(() -> {
                try {
                    work.run();
                    result.complete(null);
                } catch (Throwable e) {
                    result.completeExceptionally(e);
                }
            }, "sender");
            thread.setDaemon(true);
            sender = thread;
            thread.start();
            try {
                thread.join();
                result.get();
            } catch (InterruptedException e) {
                throw new InterruptException(e);
            } catch (ExecutionException e) {
                throw new AssertionError("The sender thread failed", e.getCause());
            }
        }
    }
}
