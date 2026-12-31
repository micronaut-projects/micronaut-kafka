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

import io.micronaut.core.annotation.Internal;
import org.jspecify.annotations.Nullable;
import org.apache.kafka.clients.consumer.ConsumerGroupMetadata;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.Callback;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.Metric;
import org.apache.kafka.common.MetricName;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.errors.InterruptException;
import org.apache.kafka.common.errors.InvalidPidMappingException;
import org.apache.kafka.common.errors.TransactionAbortedException;
import org.apache.kafka.common.metrics.KafkaMetric;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;
import java.util.function.Supplier;

/**
 * Wraps a transactional Kafka producer and recreates it when Kafka expires the transactional id.
 *
 * @param <K> The key type
 * @param <V> The value type
 */
@Internal
public final class RecoveringTransactionalProducer<K, V> implements Producer<K, V> {
    private static final Logger LOG = LoggerFactory.getLogger(RecoveringTransactionalProducer.class);

    private final Supplier<Producer<K, V>> producerSupplier;
    private final @Nullable String transactionalId;
    /**
     * Guards the state that the callbacks of the sends need: {@link #closed}, {@link #aborting},
     * {@link #inTransaction}, {@link #generation} and {@link #recoveryExecutor}. The callbacks run on the sender thread of the Kafka client,
     * and the client may wait for that thread, for example in send() when its buffer is full, which this class calls
     * while it holds its monitor. So the callbacks take only this lock. It is never held while calling the client,
     * completing a send or running a callback, and the monitor is never acquired while holding it. Writers of these
     * fields hold both, so either is enough to read them.
     */
    private final Object stateLock = new Object();
    private final List<PendingSend<K, V>> pendingSends = new ArrayList<>();
    /**
     * Guarded by the monitor. The offsets that were added to the transaction, and the producer that has them. After a
     * replay that is not the current producer, and they have to be added again before the commit.
     */
    private final List<TransactionOffsets> transactionOffsets = new ArrayList<>();
    private @Nullable Producer<K, V> offsetsProducer;
    /**
     * Guarded by {@link #stateLock}. Why the last replay failed, or could not send a record again that had already
     * succeeded. The transaction can only be aborted then.
     */
    private @Nullable Exception replayFailure;
    private @Nullable ExecutorService recoveryExecutor;
    /**
     * Set while the current thread invokes a callback of this producer, to the transaction that the callback may use.
     */
    private final ThreadLocal<Transaction> callbackTransaction = new ThreadLocal<>();
    private @Nullable Producer<K, V> producer;
    private boolean closed;
    private boolean aborting;
    private boolean inTransaction;
    private long generation;
    /**
     * Guarded by the monitor. The last transaction that has begun. Unlike the generation, it doesn't change when the
     * transaction is replayed.
     */
    private Transaction transaction = new Transaction(stateLock);
    /**
     * Guarded by the monitor. Whether the client commits the transaction or adds offsets to it.
     */
    private boolean busy;
    /**
     * Guarded by the monitor. Whether a commit has started. While it waits for the sends, it only accepts those of their
     * callbacks, and no others once it is {@link #busy}.
     */
    private boolean committing;

    public RecoveringTransactionalProducer(Supplier<Producer<K, V>> producerSupplier, @Nullable String transactionalId) {
        this.producerSupplier = producerSupplier;
        this.transactionalId = transactionalId;
    }

    @Override
    public synchronized void initTransactions() {
        currentProducer();
    }

    @Override
    public synchronized void beginTransaction() {
        checkNotBusy();
        try {
            currentProducer().beginTransaction();
            startTransaction();
        } catch (RuntimeException e) {
            if (!isTransactionalIdExpired(e)) {
                throw e;
            }
            Producer<K, V> current = replaceProducer();
            current.beginTransaction();
            startTransaction();
        }
    }

    @Override
    public void sendOffsetsToTransaction(Map<TopicPartition, OffsetAndMetadata> offsets, ConsumerGroupMetadata groupMetadata) {
        // A copy, because the caller may change the map while this waits for the sends, and a replay needs the same offsets
        TransactionOffsets added = new TransactionOffsets(new HashMap<>(offsets), groupMetadata);
        runAfterPendingSends(current -> {
            addMissingOffsets(current);
            current.sendOffsetsToTransaction(added.offsets(), added.groupMetadata());
            synchronized (this) {
                transactionOffsets.add(added);
                offsetsProducer = current;
            }
        }, false);
    }

    @Override
    public void commitTransaction() {
        runAfterPendingSends(current -> {
            addMissingOffsets(current);
            current.commitTransaction();
        }, true);
    }

    /**
     * The future of a record that had already succeeded can't report that it is missing in the transaction.
     */
    private void checkReplay() {
        Exception failure;
        synchronized (stateLock) {
            failure = replayFailure;
        }
        if (failure != null) {
            throw new KafkaException("The transactional id expired, and the transaction could not be sent again", failure);
        }
    }

    /**
     * Adds the offsets of the transaction again if it was replayed. The caller doesn't hold the monitor, because the
     * client waits for its sender thread.
     */
    private void addMissingOffsets(Producer<K, V> current) {
        List<TransactionOffsets> missing;
        synchronized (this) {
            if (offsetsProducer == current) {
                return;
            }
            missing = List.copyOf(transactionOffsets);
        }
        for (TransactionOffsets offsets : missing) {
            current.sendOffsetsToTransaction(offsets.offsets(), offsets.groupMetadata());
        }
        synchronized (this) {
            offsetsProducer = current;
        }
    }

    /**
     * Calls the client without the monitor, because it waits for the callbacks of the sends, and they may use this
     * producer. Until it returns, the transaction is busy: it can't be ended by another method or replayed.
     */
    private void runAfterPendingSends(ProducerOperation<K, V> operation, boolean completesTransaction) {
        Transaction expectedTransaction;
        synchronized (this) {
            checkCallbackTransaction();
            checkNotBusy();
            if (completesTransaction) {
                if (committing) {
                    throw new IllegalStateException("The transaction is already being committed");
                }
                // Before the first wait, because other threads could otherwise keep the commit waiting for their sends
                committing = true;
            }
            expectedTransaction = transaction;
        }
        try {
            Producer<K, V> current = awaitPendingSendsAndSetBusy(expectedTransaction, completesTransaction);
            boolean succeeded = false;
            try {
                runWithRecovery(operation, current);
                succeeded = true;
            } finally {
                synchronized (this) {
                    busy = false;
                    committing = false;
                    if (succeeded && completesTransaction) {
                        completeTransaction();
                    } else {
                        recoverIfNeeded();
                    }
                }
            }
        } finally {
            // If the recovery has failed. Once the transaction is not busy, because a callback may abort it
            expectedTransaction.runCallbacksInBackground();
        }
    }

    private Producer<K, V> awaitPendingSendsAndSetBusy(Transaction expectedTransaction, boolean completesTransaction) {
        boolean ready = false;
        try {
            while (true) {
                List<PendingSend<K, V>> awaitedSends = awaitPendingSends(expectedTransaction);
                synchronized (this) {
                    checkNotBusy();
                    checkTransaction(expectedTransaction);
                    // The callbacks may have sent other records, which may have failed or wait for a recovery. Only the
                    // commit has to know, and offsets don't, because other threads may send all the time
                    if (!completesTransaction || awaitedSends.equals(pendingSends)) {
                        Producer<K, V> current = currentProducer();
                        busy = true;
                        ready = true;
                        return current;
                    }
                }
            }
        } finally {
            if (!ready && completesTransaction) {
                synchronized (this) {
                    if (transaction == expectedTransaction) {
                        committing = false;
                    }
                }
            }
        }
    }

    private void runWithRecovery(ProducerOperation<K, V> operation, Producer<K, V> current) {
        // Not as part of the operation, because the cause can be an expired transactional id, and no other recovery helps
        checkReplay();
        try {
            operation.run(current);
        } catch (RuntimeException e) {
            if (!isTransactionalIdExpired(e)) {
                throw e;
            }
            Producer<K, V> replacement;
            Transaction replayed;
            synchronized (this) {
                if (closed) {
                    throw e;
                }
                try {
                    replayTransaction();
                } catch (RuntimeException failure) {
                    // Nothing else completes the records that were sent while the client was busy
                    failSends(send -> true, failure);
                    // Their callers know that they have failed, so a later recovery must not send them
                    pendingSends.forEach(send -> send.awaitsRecovery().set(false));
                    throw failure;
                }
                replacement = currentProducer();
                replayed = transaction;
            }
            replayed.runCallbacksInBackground();
            checkReplay();
            operation.run(replacement);
        }
    }

    /**
     * Schedules the recovery that {@link #recoverAndReplay} skipped while the transaction was busy.
     */
    private void recoverIfNeeded() {
        synchronized (stateLock) {
            if (!closed && inTransaction && pendingSends.stream().anyMatch(send -> send.awaitsRecovery().get())) {
                long currentGeneration = generation;
                recoveryExecutor().execute(() -> recoverAndReplay(currentGeneration));
            }
        }
    }

    @Override
    public void abortTransaction() {
        RuntimeException failure = new TransactionAbortedException();
        Transaction aborted;
        synchronized (this) {
            checkCallbackTransaction();
            checkNotBusy();
            setAborting(true);
            aborted = transaction;
            failSends(send -> send.awaitsRecovery().get(), failure);
        }
        try {
            // Before those of the sends that the client aborts. Not on this thread, because they may wait for these sends
            aborted.runCallbacksInBackground();
            Producer<K, V> current;
            synchronized (this) {
                current = currentProducer();
            }
            // Waits for the callbacks of the pending sends, and they may use this producer, so don't hold the monitor
            current.abortTransaction();
            synchronized (stateLock) {
                replayFailure = null;
            }
        } finally {
            synchronized (this) {
                setAborting(false);
                failTransaction(failure);
            }
            aborted.runCallbacks();
        }
    }

    @Override
    public synchronized void registerMetricForSubscription(KafkaMetric metric) {
        currentProducer().registerMetricForSubscription(metric);
    }

    @Override
    public synchronized void unregisterMetricFromSubscription(KafkaMetric metric) {
        currentProducer().unregisterMetricFromSubscription(metric);
    }

    @Override
    public Future<RecordMetadata> send(ProducerRecord<K, V> record) {
        return send(record, null);
    }

    @Override
    public Future<RecordMetadata> send(ProducerRecord<K, V> record, @Nullable Callback callback) {
        PendingSend<K, V> pendingSend;
        List<Runnable> notifications = new ArrayList<>();
        synchronized (this) {
            // First, so that a send that is rejected because this producer is closed is not registered
            currentProducer();
            checkSend();
            pendingSend = new PendingSend<>(record, callback, transaction);
            pendingSends.add(pendingSend);
            dispatchSend(generation, pendingSend, notifications);
        }
        notifications.forEach(Runnable::run);
        return pendingSend.future();
    }

    /**
     * The Kafka client also rejects a record outside of a transaction, but only once it is in its buffer, so it could
     * send that record in the next transaction.
     */
    private void checkSend() {
        checkCallbackTransaction();
        if (aborting) {
            throw new IllegalStateException("The transaction is being aborted");
        }
        // As the Kafka client does after an error. The record could otherwise start another recovery
        checkReplay();
        if (!inTransaction) {
            throw new IllegalStateException("No transaction is in progress");
        }
        if (committing && (busy || callbackTransaction.get() == null)) {
            throw new IllegalStateException("The transaction is being committed");
        }
    }

    @Override
    public void flush() {
        Producer<K, V> current;
        List<PendingSend<K, V>> sends;
        synchronized (this) {
            current = currentProducer();
            sends = List.copyOf(pendingSends);
        }
        // Waits for all callbacks without a time limit, and they may use this producer, so don't hold the monitor
        current.flush();
        // If the transactional id expired, the sends complete once they are sent again
        // A callback can't wait for its own end, or for callbacks that run after it, but only for the results
        boolean onlyResults = callbackTransaction.get() != null;
        for (PendingSend<K, V> send : sends) {
            try {
                if (onlyResults) {
                    send.future().get();
                } else {
                    send.notified().await();
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new InterruptException(e);
            } catch (ExecutionException e) {
                // The send has a result, which its future and callback report
                LOG.trace("Flushed a failed transactional send: {}", e.getMessage(), e);
            }
        }
    }

    @Override
    public synchronized List<PartitionInfo> partitionsFor(String topic) {
        return currentProducer().partitionsFor(topic);
    }

    @Override
    public synchronized Map<MetricName, ? extends Metric> metrics() {
        return currentProducer().metrics();
    }

    @Override
    public synchronized Uuid clientInstanceId(Duration timeout) {
        return currentProducer().clientInstanceId(timeout);
    }

    @Override
    public void close() {
        close(Duration.ofSeconds(30));
    }

    @Override
    public void close(Duration timeout) {
        Producer<K, V> current;
        RuntimeException failure = new KafkaException("Producer is closed");
        Transaction ended;
        synchronized (this) {
            if (closed) {
                return;
            }
            synchronized (stateLock) {
                closed = true;
                if (recoveryExecutor != null) {
                    recoveryExecutor.shutdownNow();
                }
            }
            failSends(send -> send.awaitsRecovery().get(), failure);
            current = producer;
            producer = null;
            ended = transaction;
        }
        // Before those of the sends that the client fails. Not on this thread, because they may wait for these sends
        ended.runCallbacksInBackground();
        // Waits for the callbacks of the pending sends, and they may use this producer, so don't hold the monitor
        closeProducer(current, timeout);
        synchronized (this) {
            failTransaction(failure);
        }
        ended.runCallbacks();
    }

    private Producer<K, V> currentProducer() {
        if (closed) {
            throw new IllegalStateException("Producer is already closed");
        }
        if (producer == null) {
            producer = producerSupplier.get();
            producer.initTransactions();
        }
        return producer;
    }

    /**
     * Sends the record. The caller holds the monitor, and the client invokes the callback on this thread if the send
     * fails immediately. The callback of the caller must not run with the monitor.
     *
     * @param notifications If the send has a result immediately, gets the callback, which the caller runs once it has
     *                      released the monitor. Null for a replay, whose results are added to the callbacks of the
     *                      {@link Transaction}: the other records are sent before this callback can run, and their
     *                      callbacks must not overtake it
     */
    private void dispatchSend(long currentGeneration, PendingSend<K, V> pendingSend, @Nullable List<Runnable> notifications) {
        Producer<K, V> current = currentProducer();
        pendingSend.awaitsRecovery().set(false);
        AtomicReference<@Nullable Thread> dispatcher = new AtomicReference<>(Thread.currentThread());
        try {
            current.send(pendingSend.record(), (metadata, exception) ->
                handleSendResult(currentGeneration, pendingSend, metadata, exception, dispatcher.get() == Thread.currentThread(), notifications));
        } catch (RuntimeException e) {
            handleSendResult(currentGeneration, pendingSend, null, e, true, notifications);
        } finally {
            dispatcher.set(null);
        }
    }

    /**
     * @param immediate Whether the thread that sends the record calls this. It holds the monitor
     * @param notifications See {@link #dispatchSend}
     */
    private void handleSendResult(long callbackGeneration, PendingSend<K, V> pendingSend, @Nullable RecordMetadata metadata, @Nullable Exception exception,
                                  boolean immediate, @Nullable List<Runnable> notifications) {
        Runnable notification = () -> notifyCallback(pendingSend, metadata, exception);
        Transaction sendTransaction = pendingSend.transaction();
        boolean runNow = false;
        synchronized (stateLock) {
            if (callbackGeneration != generation || !inTransaction) {
                return;
            }
            if (!closed && !aborting && exception != null && isTransactionalIdExpired(exception)) {
                pendingSend.awaitsRecovery().set(true);
                recoveryExecutor().execute(() -> recoverAndReplay(callbackGeneration));
                return;
            }
            // Here, so that a recovery can't start in between and send it again
            if (!pendingSend.claim()) {
                if (exception != null) {
                    replayFailure = exception;
                }
                return;
            }
            if (immediate && notifications != null) {
                notifications.add(notification);
            } else if (immediate || sendTransaction.callbackRunning || !sendTransaction.callbacks.isEmpty()) {
                // Not by the sender thread once the earlier ones have ended, because the client may need that thread
                sendTransaction.callbacks.add(notification);
            } else {
                sendTransaction.callbackRunning = true;
                runNow = true;
            }
        }
        // Before the callbacks that have to run first, because they may wait for this result
        pendingSend.complete(metadata, exception);
        if (runNow) {
            try {
                notification.run();
            } finally {
                sendTransaction.endCallbacks();
            }
        }
    }

    private void recoverAndReplay(long callbackGeneration) {
        Producer<K, V> replacement = null;
        Transaction replayed;
        synchronized (this) {
            // See recoverIfNeeded() for a busy transaction
            if (closed || aborting || busy || callbackGeneration != generation || !inTransaction) {
                return;
            }
            replayed = transaction;
            try {
                replayTransaction();
                replacement = producer;
            } catch (RuntimeException e) {
                LOG.warn("Failed to recover transactional producer [{}] after transactional id expiration: {}", transactionalId, e.getMessage(), e);
                failTransaction(e);
            }
        }
        // A callback may wait for a send that needs another recovery, so it must not block the recovery thread
        replayed.runCallbacksInBackground();
        if (replacement != null) {
            flushInBackground(replacement);
        }
    }

    /**
     * The sends may have been flushed before they were sent again, so don't leave them in a batch. The flush waits for
     * their callbacks, which may wait for a send that needs another recovery, so it must not block the recovery thread.
     */
    private void flushInBackground(Producer<K, V> replacement) {
        Thread.ofVirtual().name("kafka-transactional-flush").start(() -> {
            try {
                replacement.flush();
            } catch (RuntimeException e) {
                // Such as when it was closed in the meantime
                LOG.debug("Error flushing the replayed sends of transactional producer [{}]: {}", transactionalId, e.getMessage(), e);
            }
        });
    }

    private ExecutorService recoveryExecutor() {
        if (recoveryExecutor == null) {
            recoveryExecutor = Executors.newSingleThreadExecutor(r -> {
                var t = new Thread(r, "kafka-transactional-recovery");
                t.setDaemon(true);
                return t;
            });
        }
        return recoveryExecutor;
    }

    /**
     * Once the caller has released the monitor, it must run the callbacks of the {@link Transaction}.
     */
    private void replayTransaction() {
        LOG.debug("Recreating transactional producer for transactional.id [{}] after Kafka expired the producer id", transactionalId);
        // First, so that the sends that fail because the previous producer is closed are ignored, and not completed
        synchronized (stateLock) {
            generation++;
            replayFailure = null;
        }
        try {
            Producer<K, V> current = replaceProducer();
            current.beginTransaction();
        } catch (RuntimeException e) {
            // The records are lost, also those that had succeeded, so a commit must not succeed
            synchronized (stateLock) {
                replayFailure = e;
            }
            throw e;
        }
        for (PendingSend<K, V> pendingSend : pendingSends) {
            dispatchSend(generation, pendingSend, null);
        }
        synchronized (stateLock) {
            inTransaction = true;
        }
    }

    private Producer<K, V> replaceProducer() {
        Producer<K, V> previous = producer;
        producer = producerSupplier.get();
        try {
            producer.initTransactions();
        } finally {
            // Also if that fails, because nothing refers to the previous producer any more
            closeInBackground(previous);
        }
        return producer;
    }

    /**
     * The client is called without the monitor, but the other transaction methods must not run until that has ended.
     */
    private void checkNotBusy() {
        if (aborting || busy) {
            throw new IllegalStateException("Another method that uses the transaction has not ended yet");
        }
    }

    private void checkTransaction(Transaction expectedTransaction) {
        if (transaction != expectedTransaction) {
            throw new IllegalStateException("The transaction has ended, and another one has begun");
        }
    }

    /**
     * A callback may run late, once its transaction has ended. What it does then must not become part of another one.
     */
    private void checkCallbackTransaction() {
        Transaction expectedTransaction = callbackTransaction.get();
        if (expectedTransaction != null) {
            checkTransaction(expectedTransaction);
        }
    }

    private void setAborting(boolean value) {
        synchronized (stateLock) {
            aborting = value;
        }
    }

    private void startTransaction() {
        synchronized (stateLock) {
            inTransaction = true;
            generation++;
            replayFailure = null;
        }
        transaction = new Transaction(stateLock);
        if (callbackTransaction.get() != null) {
            // The callback that begins a transaction may use it
            callbackTransaction.set(transaction);
        }
        clearTransaction();
    }

    private void completeTransaction() {
        synchronized (stateLock) {
            inTransaction = false;
        }
        clearTransaction();
    }

    private void clearTransaction() {
        committing = false;
        pendingSends.clear();
        transactionOffsets.clear();
        offsetsProducer = null;
    }

    /**
     * Completes the sends that match and have no result yet, and adds their callbacks to those of the
     * {@link Transaction}, in one step, so that the callback of a later send can't get in between. The caller holds the
     * monitor. Once it has released it, it must run the callbacks. All results come before them, because a callback may
     * wait for another send.
     */
    private void failSends(Predicate<PendingSend<K, V>> filter, RuntimeException exception) {
        List<PendingSend<K, V>> failedSends = new ArrayList<>();
        synchronized (stateLock) {
            for (PendingSend<K, V> send : pendingSends) {
                if (filter.test(send) && send.claim()) {
                    failedSends.add(send);
                    send.transaction().callbacks.add(() -> notifyCallback(send, null, exception));
                }
            }
        }
        failedSends.forEach(send -> send.complete(null, exception));
    }

    /**
     * Ends the transaction and fails the sends that have not completed, such as the ones that wait for a recovery.
     */
    private void failTransaction(RuntimeException exception) {
        failSends(send -> true, exception);
        completeTransaction();
    }

    private void notifyCallback(PendingSend<K, V> send, @Nullable RecordMetadata metadata, @Nullable Exception exception) {
        // Another thread may be about to do this
        send.complete(metadata, exception);
        // A callback can cause another one on the same thread
        Transaction previous = callbackTransaction.get();
        callbackTransaction.set(send.transaction());
        try {
            if (send.callback() != null) {
                send.callback().onCompletion(metadata, exception);
            }
        } catch (RuntimeException e) {
            // As the Kafka client does, so that the other callbacks are invoked
            LOG.error("Error executing the callback of a transactional send: {}", e.getMessage(), e);
        } finally {
            if (previous == null) {
                callbackTransaction.remove();
            } else {
                callbackTransaction.set(previous);
            }
            send.notified().countDown();
        }
    }

    /**
     * @return The sends, which have all succeeded
     */
    private List<PendingSend<K, V>> awaitPendingSends(Transaction expectedTransaction) {
        List<PendingSend<K, V>> sends;
        synchronized (this) {
            checkNotBusy();
            checkTransaction(expectedTransaction);
            sends = List.copyOf(pendingSends);
        }
        try {
            for (PendingSend<K, V> send : sends) {
                send.future().get();
            }
            // As with the Kafka client, the callbacks have ended before the transaction does. See flush() for callbacks
            if (callbackTransaction.get() == null) {
                for (PendingSend<K, V> send : sends) {
                    send.notified().await();
                }
            }
            return sends;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new KafkaException("Interrupted while awaiting transactional send completion", e);
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof RuntimeException runtimeException) {
                throw runtimeException;
            }
            throw new KafkaException("Transactional send failed", cause);
        }
    }

    private static boolean isTransactionalIdExpired(Throwable throwable) {
        Throwable current = throwable;
        while (current != null) {
            if (current instanceof InvalidPidMappingException) {
                return true;
            }
            current = current.getCause();
        }
        return false;
    }

    /**
     * Closes a replaced producer. That waits for its sender thread, which may be running a callback that needs the
     * monitor, and the caller holds the monitor. Nothing depends on the replaced producer, so don't wait for it.
     */
    private static void closeInBackground(@Nullable Producer<?, ?> producer) {
        if (producer != null) {
            Thread.ofVirtual().name("kafka-transactional-close").start(() -> closeProducer(producer, Duration.ZERO));
        }
    }

    private static void closeProducer(@Nullable Producer<?, ?> producer, Duration timeout) {
        if (producer == null) {
            return;
        }
        try {
            producer.close(timeout);
        } catch (Exception e) {
            LOG.debug("Error closing expired transactional producer: {}", e.getMessage(), e);
        }
    }

    /**
     * A transaction with the callbacks that have to wait. Every transaction has its own, so that it doesn't wait for a
     * callback of an earlier one.
     */
    private static final class Transaction {
        /**
         * The lock of the state of the producer, because a callback is added together with the result of its send.
         */
        private final Object lock;
        /**
         * Guarded by {@link #lock}. The callbacks that can't run yet, in the order of their results. While there
         * are any, or one runs, the others are added too, so that the callbacks of a partition keep the order of the
         * sends. Whoever adds one must see to it that they are run, unless a callback runs.
         */
        private final Queue<Runnable> callbacks = new ArrayDeque<>();
        /**
         * Guarded by {@link #lock}. Whether a thread runs one of the callbacks that have to keep their order.
         */
        private boolean callbackRunning;

        private Transaction(Object lock) {
            this.lock = lock;
        }

        /**
         * Runs the callbacks that had to wait, unless another thread runs one, which then sees to the others. The
         * caller doesn't hold the monitor, and is not the sender thread of the client: a callback may flush, which the
         * client doesn't allow there.
         */
        private void runCallbacks() {
            int count;
            synchronized (lock) {
                if (callbackRunning || callbacks.isEmpty()) {
                    return;
                }
                callbackRunning = true;
                // Not those that are added in the meantime, because there may always be another one
                count = callbacks.size();
            }
            try {
                while (count-- > 0) {
                    Runnable callback;
                    synchronized (lock) {
                        callback = callbacks.remove();
                    }
                    callback.run();
                }
            } finally {
                endCallbacks();
            }
        }

        private void endCallbacks() {
            synchronized (lock) {
                callbackRunning = false;
            }
            runCallbacksInBackground();
        }

        private void runCallbacksInBackground() {
            synchronized (lock) {
                if (callbackRunning || callbacks.isEmpty()) {
                    return;
                }
            }
            Thread.ofPlatform().daemon().name("kafka-transactional-callbacks").start(this::runCallbacks);
        }
    }

    /**
     * @param record The record
     * @param callback The callback of the caller
     * @param transaction The transaction
     * @param future The future of the caller
     * @param claimed Whether the send has a result. A send that is replayed can get more than one
     * @param awaitsRecovery Whether the transactional id had expired, so that the send has to be repeated
     * @param notified Released once the callback has returned
     * @param <K> The key type
     * @param <V> The value type
     */
    private record PendingSend<K, V>(ProducerRecord<K, V> record,
                                     @Nullable Callback callback,
                                     Transaction transaction,
                                     CompletableFuture<RecordMetadata> future,
                                     AtomicBoolean claimed,
                                     AtomicBoolean awaitsRecovery,
                                     CountDownLatch notified) {
        private PendingSend(ProducerRecord<K, V> record, @Nullable Callback callback, Transaction transaction) {
            this(record, callback, transaction, new SendFuture(), new AtomicBoolean(), new AtomicBoolean(), new CountDownLatch(1));
        }

        /**
         * @return Whether this is the first result, in which case the caller must complete the send and notify the callback
         */
        private boolean claim() {
            return claimed.compareAndSet(false, true);
        }

        private void complete(@Nullable RecordMetadata metadata, @Nullable Exception exception) {
            if (exception == null) {
                future.complete(metadata);
            } else {
                future.completeExceptionally(exception);
            }
        }
    }

    /**
     * Can't be cancelled, like the futures of the Kafka client. This class waits for it, and the record is sent anyway.
     */
    private static final class SendFuture extends CompletableFuture<RecordMetadata> {
        @Override
        public boolean cancel(boolean mayInterruptIfRunning) {
            return false;
        }
    }

    private record TransactionOffsets(Map<TopicPartition, OffsetAndMetadata> offsets, ConsumerGroupMetadata groupMetadata) {
    }

    @FunctionalInterface
    private interface ProducerOperation<K, V> {
        void run(Producer<K, V> producer);
    }
}
