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
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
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
     * while it holds its monitor. So the callbacks take only this lock. It is never held while calling the client or
     * completing a send, and the monitor is never acquired while holding it. Writers of these fields hold both, so
     * either is enough to read them.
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
     * Guarded by {@link #stateLock}. Why a record that had already succeeded could not be sent again by the last replay.
     */
    private @Nullable Exception replayFailure;
    private @Nullable ExecutorService recoveryExecutor;
    /**
     * The last callbacks that a recovery has started. Only the recovery thread uses this field.
     */
    private CompletableFuture<Void> recoveryCallbacks = CompletableFuture.completedFuture(null);
    /**
     * Set while the current thread invokes a callback for this producer.
     */
    private final ThreadLocal<Boolean> inCallback = new ThreadLocal<>();
    private @Nullable Producer<K, V> producer;
    private boolean closed;
    private boolean aborting;
    private boolean inTransaction;
    private long generation;
    /**
     * Guarded by the monitor. Unlike the generation, it doesn't change when the transaction is replayed.
     */
    private long transactionNumber;
    /**
     * Guarded by the monitor. Whether the client commits the transaction or adds offsets to it.
     */
    private boolean busy;
    /**
     * Guarded by the monitor. Whether the transaction is busy with a commit, which accepts no other records.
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
            checkReplay();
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
            checkReplay();
            addMissingOffsets(current);
            current.commitTransaction();
        }, true);
    }

    /**
     * The future of a record that had already succeeded can't report that it is missing in the replayed transaction.
     */
    private void checkReplay() {
        Exception failure;
        synchronized (stateLock) {
            failure = replayFailure;
        }
        if (failure != null) {
            throw new KafkaException("A record of the transaction could not be sent again", failure);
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
        List<Runnable> notifications = new ArrayList<>();
        try {
            Producer<K, V> current = awaitPendingSendsAndSetBusy(completesTransaction);
            boolean succeeded = false;
            try {
                runWithRecovery(operation, current, notifications);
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
            notifications.forEach(Runnable::run);
        }
    }

    private Producer<K, V> awaitPendingSendsAndSetBusy(boolean completesTransaction) {
        long expectedTransaction;
        synchronized (this) {
            expectedTransaction = transactionNumber;
        }
        while (true) {
            List<PendingSend<K, V>> awaitedSends = awaitPendingSends(expectedTransaction);
            synchronized (this) {
                checkNotBusy();
                checkTransaction(expectedTransaction);
                // The callbacks may have sent other records, which may have failed or wait for a recovery
                if (awaitedSends.equals(pendingSends)) {
                    Producer<K, V> current = currentProducer();
                    busy = true;
                    committing = completesTransaction;
                    return current;
                }
            }
        }
    }

    private void runWithRecovery(ProducerOperation<K, V> operation, Producer<K, V> current, List<Runnable> notifications) {
        try {
            operation.run(current);
        } catch (RuntimeException e) {
            if (!isTransactionalIdExpired(e)) {
                throw e;
            }
            Producer<K, V> replacement;
            synchronized (this) {
                if (closed) {
                    throw e;
                }
                try {
                    replayTransaction(notifications);
                } catch (RuntimeException replayFailure) {
                    // Nothing else completes the records that were sent while the client was busy
                    for (PendingSend<K, V> send : pendingSends) {
                        if (send.claim()) {
                            send.complete(null, replayFailure);
                            notifications.add(() -> notifyCallback(send, null, replayFailure));
                        }
                    }
                    throw replayFailure;
                }
                replacement = currentProducer();
            }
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
        List<PendingSend<K, V>> failedSends;
        synchronized (this) {
            checkNotBusy();
            setAborting(true);
            failedSends = failSendsAwaitingRecovery(failure);
        }
        try {
            Producer<K, V> current;
            synchronized (this) {
                current = currentProducer();
            }
            // Waits for the callbacks of the pending sends, and they may use this producer, so don't hold the monitor
            current.abortTransaction();
        } finally {
            synchronized (this) {
                setAborting(false);
                failedSends.addAll(failTransaction());
            }
            completeFailedSends(failedSends, failure);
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
            Producer<K, V> current = currentProducer();
            if (!inTransaction) {
                return current.send(record, callback);
            }
            if (committing) {
                throw new IllegalStateException("The transaction is being committed");
            }
            pendingSend = new PendingSend<>(record, callback);
            pendingSends.add(pendingSend);
            dispatchSend(generation, pendingSend, notifications);
        }
        notifications.forEach(Runnable::run);
        return pendingSend.future();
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
        // A callback can't wait for its own end, or for callbacks that this thread runs after it, but only for the results
        boolean onlyResults = inCallback.get() != null;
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
        List<PendingSend<K, V>> failedSends;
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
            failedSends = failSendsAwaitingRecovery(failure);
            current = producer;
            producer = null;
        }
        // Waits for the callbacks of the pending sends, and they may use this producer, so don't hold the monitor
        closeProducer(current, timeout);
        synchronized (this) {
            failedSends.addAll(failTransaction());
        }
        completeFailedSends(failedSends, failure);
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
     * fails immediately. That callback must not run with the monitor, so it is added to the notifications, which the
     * caller runs once it has released the monitor.
     */
    private void dispatchSend(long currentGeneration, PendingSend<K, V> pendingSend, List<Runnable> notifications) {
        Producer<K, V> current = currentProducer();
        pendingSend.awaitsRecovery().set(false);
        AtomicReference<@Nullable Thread> dispatcher = new AtomicReference<>(Thread.currentThread());
        try {
            current.send(pendingSend.record(), (metadata, exception) -> {
                Runnable notification = handleSendResult(currentGeneration, pendingSend, metadata, exception);
                if (notification == null) {
                    return;
                }
                if (dispatcher.get() == Thread.currentThread()) {
                    notifications.add(notification);
                } else {
                    notification.run();
                }
            });
        } catch (RuntimeException e) {
            Runnable notification = handleSendResult(currentGeneration, pendingSend, null, e);
            if (notification != null) {
                notifications.add(notification);
            }
        } finally {
            dispatcher.set(null);
        }
    }

    /**
     * @return The notification of the callback, or null if there is nothing to notify it of
     */
    private @Nullable Runnable handleSendResult(long callbackGeneration, PendingSend<K, V> pendingSend, @Nullable RecordMetadata metadata, @Nullable Exception exception) {
        synchronized (stateLock) {
            if (callbackGeneration != generation || !inTransaction) {
                return null;
            }
            if (!closed && !aborting && exception != null && isTransactionalIdExpired(exception)) {
                pendingSend.awaitsRecovery().set(true);
                recoveryExecutor().execute(() -> recoverAndReplay(callbackGeneration));
                return null;
            }
            // Here, so that a recovery can't start in between and send it again
            if (!pendingSend.claim()) {
                if (exception != null) {
                    replayFailure = exception;
                }
                return null;
            }
        }
        pendingSend.complete(metadata, exception);
        return () -> notifyCallback(pendingSend, metadata, exception);
    }

    private void recoverAndReplay(long callbackGeneration) {
        List<Runnable> notifications = new ArrayList<>();
        Producer<K, V> replacement = null;
        synchronized (this) {
            // See recoverIfNeeded() for a busy transaction
            if (closed || aborting || busy || callbackGeneration != generation || !inTransaction) {
                return;
            }
            try {
                replayTransaction(notifications);
                replacement = producer;
            } catch (RuntimeException e) {
                LOG.warn("Failed to recover transactional producer [{}] after transactional id expiration: {}", transactionalId, e.getMessage(), e);
                for (PendingSend<K, V> failedSend : failTransaction()) {
                    failedSend.complete(null, e);
                    notifications.add(() -> notifyCallback(failedSend, null, e));
                }
            }
        }
        runRecoveryCallbacks(notifications);
        if (replacement != null) {
            flushInBackground(replacement);
        }
    }

    /**
     * Runs the callbacks on another thread, after those of earlier recoveries. A callback may wait for a send that
     * needs another recovery, so it must not block the recovery thread.
     */
    private void runRecoveryCallbacks(List<Runnable> notifications) {
        if (!notifications.isEmpty()) {
            recoveryCallbacks = recoveryCallbacks.handleAsync((ignored, error) -> {
                notifications.forEach(Runnable::run);
                return null;
            }, task -> Thread.ofPlatform().daemon().name("kafka-transactional-callbacks").start(task));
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

    private void replayTransaction(List<Runnable> notifications) {
        LOG.debug("Recreating transactional producer for transactional.id [{}] after Kafka expired the producer id", transactionalId);
        // First, so that the sends that fail because the previous producer is closed are ignored, and not completed
        synchronized (stateLock) {
            generation++;
            replayFailure = null;
        }
        Producer<K, V> current = replaceProducer();
        current.beginTransaction();
        for (PendingSend<K, V> pendingSend : pendingSends) {
            dispatchSend(generation, pendingSend, notifications);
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

    private void checkTransaction(long expectedTransaction) {
        if (transactionNumber != expectedTransaction) {
            throw new IllegalStateException("The transaction has ended, and another one has begun");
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
        transactionNumber++;
        clearTransaction();
    }

    private void completeTransaction() {
        synchronized (stateLock) {
            inTransaction = false;
        }
        clearTransaction();
    }

    private void clearTransaction() {
        pendingSends.clear();
        transactionOffsets.clear();
        offsetsProducer = null;
    }

    /**
     * Completes the sends that only a recovery could complete, once there will be none. The client then waits for its
     * callbacks, and those may wait for one of these sends.
     *
     * @return The sends whose callbacks to invoke once the monitor is released
     */
    private List<PendingSend<K, V>> failSendsAwaitingRecovery(RuntimeException exception) {
        List<PendingSend<K, V>> failedSends = new ArrayList<>();
        for (PendingSend<K, V> send : pendingSends) {
            if (send.awaitsRecovery().get() && send.claim()) {
                send.complete(null, exception);
                failedSends.add(send);
            }
        }
        return failedSends;
    }

    /**
     * Ends the transaction and fails the sends that have not completed, such as the ones that wait for a recovery.
     *
     * @return The sends to complete once the monitor is released
     */
    private List<PendingSend<K, V>> failTransaction() {
        List<PendingSend<K, V>> failedSends = pendingSends.stream()
            .filter(PendingSend::claim)
            .toList();
        completeTransaction();
        return failedSends;
    }

    private void completeFailedSends(List<PendingSend<K, V>> failedSends, RuntimeException exception) {
        // All of them first, because a callback may wait for another send
        for (PendingSend<K, V> failedSend : failedSends) {
            failedSend.complete(null, exception);
        }
        for (PendingSend<K, V> failedSend : failedSends) {
            notifyCallback(failedSend, null, exception);
        }
    }

    private void notifyCallback(PendingSend<K, V> send, @Nullable RecordMetadata metadata, @Nullable Exception exception) {
        // A callback can cause another one on the same thread
        boolean nested = inCallback.get() != null;
        inCallback.set(true);
        try {
            if (send.callback() != null) {
                send.callback().onCompletion(metadata, exception);
            }
        } catch (RuntimeException e) {
            // As the Kafka client does, so that the other callbacks are invoked
            LOG.error("Error executing the callback of a transactional send: {}", e.getMessage(), e);
        } finally {
            if (!nested) {
                inCallback.remove();
            }
            send.notified().countDown();
        }
    }

    /**
     * @return The sends, which have all succeeded
     */
    private List<PendingSend<K, V>> awaitPendingSends(long expectedTransaction) {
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
            if (inCallback.get() == null) {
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
     * @param record The record
     * @param callback The callback of the caller
     * @param future The future of the caller
     * @param claimed Whether the send has a result. A send that is replayed can get more than one
     * @param awaitsRecovery Whether the transactional id had expired, so that the send has to be repeated
     * @param notified Released once the callback has returned
     * @param <K> The key type
     * @param <V> The value type
     */
    private record PendingSend<K, V>(ProducerRecord<K, V> record,
                                     @Nullable Callback callback,
                                     CompletableFuture<RecordMetadata> future,
                                     AtomicBoolean claimed,
                                     AtomicBoolean awaitsRecovery,
                                     CountDownLatch notified) {
        private PendingSend(ProducerRecord<K, V> record, @Nullable Callback callback) {
            this(record, callback, new SendFuture(), new AtomicBoolean(), new AtomicBoolean(), new CountDownLatch(1));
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
