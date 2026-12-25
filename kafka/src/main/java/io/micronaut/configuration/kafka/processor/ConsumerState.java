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
package io.micronaut.configuration.kafka.processor;

import io.micronaut.configuration.kafka.KafkaMessage;
import io.micronaut.configuration.kafka.annotation.OffsetStrategy;
import io.micronaut.configuration.kafka.exceptions.OffsetCommitExceptionLogger;
import io.micronaut.configuration.kafka.exceptions.KafkaListenerException;
import io.micronaut.configuration.kafka.scope.KafkaCustomScope;
import io.micronaut.core.annotation.Internal;
import org.jspecify.annotations.NonNull;
import org.jspecify.annotations.Nullable;
import io.micronaut.core.type.Argument;
import org.apache.kafka.clients.consumer.CommitFailedException;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerGroupMetadata;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.consumer.OffsetCommitCallback;
import org.apache.kafka.clients.producer.Callback;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.ProducerFencedException;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.reactivestreams.Publisher;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Flux;
import reactor.core.publisher.FluxSink;
import reactor.core.publisher.Mono;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.ConcurrentModificationException;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

/**
 * The internal state of the consumer.
 *
 * @author Denis Stepanov
 * @since 5.2
 */
@Internal
abstract class ConsumerState {

    protected static final Logger LOG = LoggerFactory.getLogger(KafkaConsumerProcessor.class); // NOSONAR
    private static final Duration CLOSE_TIMEOUT = Duration.ofSeconds(30);
    private static final Duration DLQ_PUBLISH_TIMEOUT = Duration.ofSeconds(5);
    private static final Duration RETRY_TOPIC_PUBLISH_RETRY_DELAY = Duration.ofSeconds(1);
    private static final String DLQ_EXCEPTION_CLASS_HEADER = "micronaut-kafka-exception-class";
    private static final String DLQ_EXCEPTION_MESSAGE_HEADER = "micronaut-kafka-exception-message";
    private static final String DLQ_ORIGINAL_TOPIC_HEADER = "micronaut-kafka-original-topic";
    private static final String DLQ_ORIGINAL_PARTITION_HEADER = "micronaut-kafka-original-partition";
    private static final String DLQ_ORIGINAL_OFFSET_HEADER = "micronaut-kafka-original-offset";
    private static final String RETRY_TOPIC_ATTEMPT_HEADER = "micronaut-kafka-retry-attempt";
    private static final String RETRY_TOPIC_DUE_TIMESTAMP_HEADER = "micronaut-kafka-retry-due-timestamp";

    protected final KafkaConsumerProcessor kafkaConsumerProcessor;
    protected final Object consumerBean;
    @Nullable
    protected final Map<TopicPartition, PartitionRetryState> topicPartitionRetries;
    protected final Map<Argument<?>, Object> boundArguments;
    protected boolean failed;
    final ConsumerInfo info;
    final Consumer<?, ?> kafkaConsumer;
    final Set<String> subscriptions;
    Set<TopicPartition> assignments;
    private @Nullable Set<TopicPartition> pausedTopicPartitions;
    private @Nullable Set<TopicPartition> pauseRequests;
    private volatile @Nullable Boolean pauseSupported;
    private @Nullable CountDownLatch startupLatch;
    private final CountDownLatch closedLatch;
    private boolean pollingStarted;
    private volatile ConsumerCloseState closedState;
    private volatile boolean shutdownRequested;
    private final AtomicBoolean closeAwaited = new AtomicBoolean();
    private final CompletableFuture<Void> shutdownFuture = new CompletableFuture<>();
    /**
     * The poll loop until it exits, and the results of the listener that are subscribed to and not yet terminated:
     * those of a non-blocking listener, which the poll loop does not wait for. Once the poll loop has exited no result
     * is subscribed to any more, so the count reaches zero once only.
     */
    private final AtomicInteger unfinishedResults = new AtomicInteger(1);
    private final CompletableFuture<Void> resultsFinished = new CompletableFuture<>();

    protected ConsumerState(
        KafkaConsumerProcessor kafkaConsumerProcessor,
        ConsumerInfo info,
        Consumer<?, ?> consumer,
        Object consumerBean
    ) {
        this.kafkaConsumerProcessor = kafkaConsumerProcessor;
        this.info = info;
        this.kafkaConsumer = consumer;
        this.consumerBean = consumerBean;
        this.boundArguments = new HashMap<>(2);
        this.subscriptions = Collections.unmodifiableSet(kafkaConsumer.subscription());
        this.assignments = Collections.emptySet();
        this.startupLatch = info.autoStartup ? null : new CountDownLatch(1);
        this.closedState = ConsumerCloseState.NOT_STARTED;
        this.closedLatch = new CountDownLatch(1);
        this.topicPartitionRetries = this.info.errorStrategy.isRetry() ? new HashMap<>() : null;
    }

    protected abstract @Nullable ConsumerRecords<?, ?> pollRecords(@Nullable Map<TopicPartition, OffsetAndMetadata> currentOffsets); // NOSONAR

    protected abstract void processRecords(ConsumerRecords<?, ?> consumerRecords, @Nullable Map<TopicPartition, OffsetAndMetadata> currentOffsets); // NOSONAR

    @Nullable
    protected abstract Map<TopicPartition, OffsetAndMetadata> getCurrentOffsets();

    protected final <T> T withKafkaScope(Supplier<T> action) {
        KafkaCustomScope kafkaScope = kafkaConsumerProcessor == null ? null : kafkaConsumerProcessor.getKafkaScope();
        if (kafkaScope == null) {
            return action.get();
        }
        return kafkaScope.execute(action);
    }

    protected final void withKafkaScope(Runnable action) {
        withKafkaScope(() -> {
            action.run();
            return null;
        });
    }

    void pause() {
        pause(assignments);
    }

    synchronized void pause(@NonNull Collection<TopicPartition> topicPartitions) {
        if (pauseRequests == null) {
            pauseRequests = new HashSet<>();
        }
        pauseRequests.addAll(topicPartitions);
    }

    synchronized void resume() {
        pauseRequests = null;
        if (startupLatch != null) {
            startupLatch.countDown();
        }
    }

    synchronized void resume(@NonNull Collection<TopicPartition> topicPartitions) {
        if (pauseRequests != null) {
            pauseRequests.removeAll(topicPartitions);
        }
        if (startupLatch != null) {
            startupLatch.countDown();
        }
    }

    synchronized boolean isPaused(@NonNull Collection<TopicPartition> topicPartitions) {
        if (startupLatch != null && startupLatch.getCount() > 0) {
            return true;
        }
        if (pauseRequests == null || pausedTopicPartitions == null) {
            return false;
        }
        return pauseRequests.containsAll(topicPartitions) && pausedTopicPartitions.containsAll(topicPartitions);
    }

    void wakeUp() {
        try {
            kafkaConsumer.wakeup();
        } catch (RuntimeException e) {
            // some Consumer implementations, such as Oracle's OKafka, do not support wakeup: the consumer then stops
            // when its current poll returns, and closing it still waits for that
            LOG.debug("Consumer {} could not be woken up, it stops when its current poll returns: {}", info.clientId, e.getMessage());
        }
        synchronized (this) {
            if (startupLatch != null) {
                startupLatch.countDown();
            }
        }
    }

    void requestShutdown() {
        shutdownRequested = true;
    }

    CompletableFuture<Void> getShutdownFuture() {
        return shutdownFuture;
    }

    /**
     * @return A future completed once no result of the listener that is subscribed to without being waited for is
     * still running, such as the publisher of a non-blocking batch listener
     */
    CompletableFuture<Void> getResultsFinished() {
        return resultsFinished;
    }

    private void resultFinished() {
        if (unfinishedResults.decrementAndGet() == 0) {
            resultsFinished.complete(null);
        }
    }

    /**
     * Subscribes to a result without waiting for it, counting it until it terminates. It is counted before it is
     * subscribed to, on the poll thread: a publisher may deliver its subscription later, on another thread, after the
     * poll loop exited. A result may subscribe to another from its own thread, after the poll loop exited, as a
     * non-blocking batch listener's does in {@link #handleResultFlux} for each of its values: the other is counted as
     * it is subscribed to, while the value is handled, so the outer result keeps the count positive until the other
     * holds a count of its own.
     *
     * @param result The result
     * @param onNext What to do with each of its values, if anything
     * @param <T> The type of its values
     */
    protected final <T> void subscribeUnwaited(Flux<T> result, java.util.function.@Nullable Consumer<? super T> onNext) {
        unfinishedResults.incrementAndGet();
        AtomicBoolean finished = new AtomicBoolean();
        Runnable finish = () -> {
            if (finished.compareAndSet(false, true)) {
                resultFinished();
            }
        };
        Flux<T> counted = result.doFinally(signal -> finish.run());
        boolean subscribed = false;
        try {
            if (onNext == null) {
                counted.subscribe();
            } else {
                counted.subscribe(onNext);
            }
            subscribed = true;
        } finally {
            if (!subscribed) {
                // subscribing threw: the result will not terminate to release its count
                finish.run();
            }
        }
    }

    boolean isActive() {
        return !shutdownFuture.isDone();
    }

    /**
     * Waits for the consumer to close, up to the close timeout. Only the first call waits, so a consumer
     * that did not close in time is not waited for again when it is closed by another shutdown step.
     */
    void close() {
        boolean closed = closedState == ConsumerCloseState.CLOSED;
        if (!closed && (pollingStarted || closedState == ConsumerCloseState.POLLING) && closeAwaited.compareAndSet(false, true)) {
            final Instant start = Instant.now();
            final Duration timeout = getCloseTimeout();
            try {
                closed = closedLatch.await(Math.max(0, timeout.toMillis()), TimeUnit.MILLISECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            if (!closed) {
                if (LOG.isTraceEnabled()) {
                    LOG.trace("Consumer {} is not closed yet (waiting {})", info.clientId, Duration.between(start, Instant.now()));
                }
                LOG.warn("Consumer {} was not closed after waiting {}", info.clientId, timeout);
            }
        }
        LOG.debug("Consumer {} is {}", info.clientId, closedState == ConsumerCloseState.CLOSED ? "closed" : "not closed");
    }

    void threadPollLoop() {
        try (kafkaConsumer) {
            holdStartup();
            while (!shutdownRequested) {
                refreshAssignmentsPollAndProcessRecords();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (WakeupException e) {
            // Closing a Kafka consumer relies on wakeup to break a blocked poll.
            LOG.debug("Consumer {} woken up during shutdown", info.clientId);
        } finally {
            try {
                onPollLoopExit();
            } finally {
                closeComplete();
                // the poll loop subscribes to no more results
                resultFinished();
            }
        }
    }

    /**
     * Invoked on the poll thread when this consumer stops polling, so that per-record state that will
     * never be completed by this consumer can be released.
     */
    protected void onPollLoopExit() {
        // no-op by default
    }

    /**
     * Invoked on the poll thread when partitions are no longer assigned to this consumer (revoked or
     * lost in a rebalance), so that per-record state for those partitions can be released.
     *
     * @param revokedPartitions the partitions that are no longer assigned
     */
    protected void onAssignmentsRevoked(Set<TopicPartition> revokedPartitions) {
        // no-op by default
    }

    /**
     * Invoked when publishing a listener result to its destination fails. The failure is handled without
     * failing the record, so this is the only signal of it. A producer callback can invoke this on a
     * producer thread.
     *
     * @param consumerRecord the record whose result could not be published
     * @param error          the publishing failure
     */
    protected void onSendToError(ConsumerRecord<?, ?> consumerRecord, Throwable error) {
        // no-op by default
    }

    private void holdStartup() throws InterruptedException {
        if (startupLatch != null) {
            startupLatch.await();
            synchronized (this) {
                startupLatch = null;
            }
        }
    }

    private void refreshAssignmentsPollAndProcessRecords() {
        refreshAssignments();
        try {
            pollAndProcessRecords();
        } catch (WakeupException e) {
            try {
                if (!failed && info.offsetStrategy != OffsetStrategy.DISABLED) {
                    kafkaConsumer.commitSync();
                }
            } catch (Exception ex) {
                LOG.warn("Error committing Kafka offsets on shutdown: {}", ex.getMessage(), ex);
            }
            throw e;
        } catch (Exception e) {
            handleException(e, null, null);
        }
    }

    private void refreshAssignments() {
        final Set<TopicPartition> newAssignments = kafkaConsumer.assignment();
        if (!newAssignments.equals(assignments)) {
            LOG.info("Consumer [{}] assignments changed: {} -> {}", info.clientId, assignments, newAssignments);
            final Set<TopicPartition> revokedPartitions = new HashSet<>(assignments);
            revokedPartitions.removeAll(newAssignments);
            assignments = Collections.unmodifiableSet(newAssignments);
            if (!revokedPartitions.isEmpty()) {
                onAssignmentsRevoked(revokedPartitions);
            }
        }
    }

    private void pollAndProcessRecords() {
        failed = true;
        // We need to retrieve current offsets in case we need to retry the current record or batch
        final Map<TopicPartition, OffsetAndMetadata> currentOffsets = getCurrentOffsets();
        // Poll records
        detectPauseSupport();
        pauseTopicPartitions();
        if (holdWhilePaused()) {
            return;
        }
        final ConsumerRecords<?, ?> consumerRecords = pollRecords(currentOffsets);
        closedState = ConsumerCloseState.POLLING;
        if (!pollingStarted) {
            pollingStarted = true;
            kafkaConsumerProcessor.publishStartedPollingEvent(kafkaConsumer);
        }
        resumeTopicPartitions();
        if (consumerRecords == null || consumerRecords.isEmpty()) {
            return; // No consumer records to process
        }
        processRecords(consumerRecords, currentOffsets);
        if (failed) {
            return;
        }
        if (info.offsetStrategy == OffsetStrategy.SYNC) {
            try {
                kafkaConsumer.commitSync();
            } catch (CommitFailedException e) {
                handleException(e, consumerRecords, null);
            }
        } else if (info.offsetStrategy == OffsetStrategy.ASYNC) {
            kafkaConsumer.commitAsync(resolveCommitCallback());
        }
    }

    private void closeComplete() {
        closedState = ConsumerCloseState.CLOSED;
        closedLatch.countDown();
        shutdownFuture.complete(null);
    }

    @NonNull
    protected Duration getCloseTimeout() {
        return CLOSE_TIMEOUT;
    }

    /**
     * Finds out once, before the first records are processed, whether the consumer can pause partitions.
     */
    private void detectPauseSupport() {
        if (pauseSupported != null) {
            return;
        }
        try {
            kafkaConsumer.paused();
            pauseSupported = true;
        } catch (KafkaException | ConcurrentModificationException | IllegalStateException e) {
            // a consumer that can pause fails like this temporarily, for example while another thread uses it
            LOG.debug("Consumer [{}] could not report its paused partitions, trying again on the next poll: {}", info.clientId, e.getMessage());
        } catch (RuntimeException e) {
            // some Consumer implementations, such as Oracle's OKafka, do not support pausing
            pauseSupported = false;
            LOG.warn("Consumer [{}] does not support pausing partitions, so it stops polling all of its partitions while any of them is paused. Error strategies that retry a record seek back to it, which only works if the consumer redelivers records after a seek; OKafka does not: {}", info.clientId, e.getMessage());
        }
    }

    /**
     * @return whether the consumer can pause partitions, which is assumed until it is known that it cannot
     */
    protected final boolean isPauseSupported() {
        return !Boolean.FALSE.equals(pauseSupported);
    }

    /**
     * Stands in for pausing on a consumer that cannot pause: it does not poll while any partition is paused, so no record
     * is fetched that would have to be fetched again, which such a consumer may not be able to do.
     *
     * @return whether the consumer is held, and must not poll
     */
    private boolean holdWhilePaused() {
        if (isPauseSupported()) {
            return false;
        }
        synchronized (this) {
            resumeTopicPartitions();
            if (pausedTopicPartitions == null || pausedTopicPartitions.isEmpty()) {
                return false;
            }
        }
        try {
            TimeUnit.MILLISECONDS.sleep(info.pollTimeout.toMillis());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            requestShutdown();
        }
        return true;
    }

    private synchronized void pauseTopicPartitions() {
        if (pauseRequests == null || pauseRequests.isEmpty()) {
            return;
        }
        // Only attempt to pause active assignments
        Set<TopicPartition> validPauseRequests = new HashSet<>(pauseRequests);
        validPauseRequests.retainAll(assignments);
        if (validPauseRequests.isEmpty()) {
            return;
        }
        LOG.trace("Pausing Kafka consumption for Consumer [{}] from topic partition: {}", info.clientId, validPauseRequests);
        if (isPauseSupported()) {
            kafkaConsumer.pause(validPauseRequests);
        }
        // record the partitions before anything else can fail, so that they are resumed later
        if (pausedTopicPartitions == null) {
            pausedTopicPartitions = new HashSet<>();
        }
        pausedTopicPartitions.addAll(validPauseRequests);
        LOG.debug("Paused Kafka consumption for Consumer [{}] from topic partition: {}", info.clientId, validPauseRequests);
    }

    private synchronized void resumeTopicPartitions() {
        if (pausedTopicPartitions == null || pausedTopicPartitions.isEmpty()) {
            // nothing was paused here, so there is nothing to resume: this also leaves alone partitions that the
            // application paused on the consumer itself
            return;
        }
        // forget the partitions that are no longer paused, for example because they were revoked
        pausedTopicPartitions.retainAll(isPauseSupported() ? kafkaConsumer.paused() : assignments);
        // only resume what was paused here: the application may have paused other partitions on the consumer itself
        final List<TopicPartition> toResume = pausedTopicPartitions.stream()
            .filter(topicPartition -> pauseRequests == null || !pauseRequests.contains(topicPartition))
            .toList();
        if (!toResume.isEmpty()) {
            LOG.debug("Resuming Kafka consumption for Consumer [{}] from topic partition: {}", info.clientId, toResume);
            if (isPauseSupported()) {
                kafkaConsumer.resume(toResume);
            }
            toResume.forEach(pausedTopicPartitions::remove);
        }
    }

    protected void handleResultFlux(
        ConsumerRecords<?, ?> consumerRecords,
        ConsumerRecord<?, ?> consumerRecord,
        String topic,
        Flux<?> publisher,
        boolean isBlocking
    ) {
        final Flux<RecordMetadata> recordMetadataProducer = publisher
            .flatMap(value -> sendToDestination(topic, value, consumerRecord, consumerRecords));

        if (isBlocking) {
            List<RecordMetadata> listRecords = recordMetadataProducer.collectList().block();
            if (LOG.isTraceEnabled()) {
                LOG.trace("Method [{}] produced record metadata: {}", info.logMethod(topic), listRecords);
            }
        } else if (LOG.isTraceEnabled()) {
            subscribeUnwaited(recordMetadataProducer, recordMetadata -> LOG.trace("Method [{}] produced record metadata: {}", info.logMethod(topic), recordMetadata));
        } else {
            subscribeUnwaited(recordMetadataProducer, null);
        }
    }

    private Publisher<RecordMetadata> sendToDestination(String topic, Object value, ConsumerRecord<?, ?> consumerRecord, ConsumerRecords<?, ?> consumerRecords) {
        if (value == null || info.sendToTopics(topic).isEmpty()) {
            return Flux.empty();
        }
        final Outgoing outgoing;
        try {
            outgoing = outgoing(topic, value);
        } catch (Exception e) {
            return handleSendToError(topic, e, consumerRecords, consumerRecord);
        }
        final Object key = consumerRecord.key();
        final Producer<?, ?> kafkaProducer;
        if (info.shouldSendOffsetsToTransaction) {
            kafkaProducer = kafkaConsumerProcessor.getTransactionalProducer(
                info.producerClientId,
                info.producerTransactionalId,
                byte[].class,
                Object.class
            );
        } else {
            kafkaProducer = kafkaConsumerProcessor.getProducer(
                Optional.ofNullable(info.producerClientId).orElseGet(() -> clientKeyId(info.groupId)),
                (Class<?>) (key != null ? key.getClass() : byte[].class),
                outgoing.type()
            );
        }
        Flux<RecordMetadata> result = Flux.create(emitter -> sendToDestination(emitter, kafkaProducer, topic, key, outgoing, consumerRecord, consumerRecords));
        return result.onErrorResume(error -> handleSendToError(topic, error, consumerRecords, consumerRecord));
    }

    private void sendToDestination(
        FluxSink<RecordMetadata> emitter,
        Producer<?, ?> kafkaProducer,
        String topic,
        Object key,
        Outgoing outgoing,
        ConsumerRecord<?, ?> consumerRecord,
        ConsumerRecords<?, ?> consumerRecords
    ) {
        try {
            if (info.shouldSendOffsetsToTransaction) {
                beginTransaction(kafkaProducer);
            }
            sendToDestination(kafkaProducer, new FluxCallback(emitter), topic, key, outgoing, consumerRecord);
            if (info.shouldSendOffsetsToTransaction) {
                endTransaction(kafkaProducer, consumerRecords);
            }
            emitter.complete();
        } catch (Exception e) {
            if (info.shouldSendOffsetsToTransaction) {
                abortTransaction(kafkaProducer, e);
            }
            emitter.error(e);
        }
    }

    @SuppressWarnings({ "rawtypes", "unchecked" })
    private void sendToDestination(Producer<?, ?> kafkaProducer, Callback callback, String topic, Object key, Outgoing outgoing, ConsumerRecord<?, ?> consumerRecord) {
        for (String destinationTopic : info.sendToTopics(topic)) {
            if (outgoing.messages() != null) {
                for (Object message : outgoing.messages()) {
                    final ProducerRecord producerRecord = createFromMessage(destinationTopic, (KafkaMessage) message);
                    kafkaProducer.send(producerRecord, callback);
                }
            } else {
                final ProducerRecord producerRecord;
                if (outgoing.value() instanceof KafkaMessage message) {
                    producerRecord = createFromMessage(destinationTopic, message);
                } else {
                    producerRecord = new ProducerRecord(destinationTopic, null, key, outgoing.value(), consumerRecord.headers());
                }
                LOG.trace("Sending record: {} for producer: {} {}", producerRecord, kafkaProducer, info.producerTransactionalId);
                kafkaProducer.send(producerRecord, callback);
            }
        }
    }

    private Outgoing outgoing(String topic, Object value) {
        // the messages that a batch listener returns arrive here one by one
        if (info.isBatch || !(value instanceof Iterable<?> values) || !info.returnsManyKafkaMessages(topic)) {
            return new Outgoing(value, null);
        }
        // it is read once, as it can be an iterable that allows no more
        final List<Object> read = new ArrayList<>();
        values.forEach(read::add);
        if (read.stream().allMatch(KafkaMessage.class::isInstance)) {
            return new Outgoing(value, read);
        }
        // the declared type can be an iterable of objects, which its serializer reads again, and none may be lost
        return new Outgoing(value instanceof Collection<?> || canBeReadAgain(values) ? value : read, null);
    }

    private static boolean canBeReadAgain(Iterable<?> values) {
        try {
            return values.iterator().hasNext();
        } catch (RuntimeException e) {
            // such as that of a stream
            return false;
        }
    }

    private void beginTransaction(Producer<?, ?> kafkaProducer) {
        try {
            LOG.trace("Beginning transaction for producer: {}", info.producerTransactionalId);
            kafkaProducer.beginTransaction();
        } catch (ProducerFencedException e) {
            kafkaConsumerProcessor.handleProducerFencedException(kafkaProducer, e);
        }
    }

    protected final void commitOffsetsOnlyToTransaction(ConsumerRecords<?, ?> consumerRecords) {
        final Producer<?, ?> kafkaProducer = kafkaConsumerProcessor.getTransactionalProducer(
            info.producerClientId,
            info.producerTransactionalId,
            byte[].class,
            Object.class
        );
        try {
            beginTransaction(kafkaProducer);
            endTransaction(kafkaProducer, consumerRecords);
        } catch (Exception e) {
            abortTransaction(kafkaProducer, e);
            throw e;
        }
    }

    private void endTransaction(Producer<?, ?> kafkaProducer, ConsumerRecords<?, ?> consumerRecords) {
        final Map<TopicPartition, OffsetAndMetadata> offsetsToCommit = new HashMap<>();
        for (TopicPartition partition : consumerRecords.partitions()) {
            List<? extends ConsumerRecord<?, ?>> partitionedRecords = consumerRecords.records(partition);
            long offset = partitionedRecords.get(partitionedRecords.size() - 1).offset();
            offsetsToCommit.put(partition, new OffsetAndMetadata(offset + 1));
        }
        sendOffsetsToTransaction(kafkaProducer, offsetsToCommit);
    }

    private void abortTransaction(Producer<?, ?> kafkaProducer, Exception e) {
        try {
            LOG.trace("Aborting transaction for producer: {} because of error: {}", info.producerTransactionalId, e.getMessage());
            kafkaProducer.abortTransaction();
        } catch (ProducerFencedException ex) {
            kafkaConsumerProcessor.handleProducerFencedException(kafkaProducer, ex);
        }
    }

    private void sendOffsetsToTransaction(Producer<?, ?> kafkaProducer, Map<TopicPartition, OffsetAndMetadata> offsetsToCommit) {
        try {
            LOG.trace("Sending offsets: {} to transaction for producer: {} and customer group id: {}", offsetsToCommit, info.producerTransactionalId, info.groupId);
            kafkaProducer.sendOffsetsToTransaction(offsetsToCommit, new ConsumerGroupMetadata(info.groupId));
            LOG.trace("Committing transaction for producer: {}", info.producerTransactionalId);
            kafkaProducer.commitTransaction();
            LOG.trace("Committed transaction for producer: {}", info.producerTransactionalId);
        } catch (ProducerFencedException e) {
            kafkaConsumerProcessor.handleProducerFencedException(kafkaProducer, e);
        }
    }

    private Publisher<RecordMetadata> handleSendToError(String topic, Throwable error, ConsumerRecords<?, ?> consumerRecords, ConsumerRecord<?, ?> consumerRecord) {
        onSendToError(consumerRecord, error);
        handleException("Error occurred processing record [" + consumerRecord + "] with Kafka reactive consumer [" + info.methodForTopic(topic) + "]: " + error.getMessage(), error, consumerRecords, consumerRecord);

        if (!info.shouldRedeliver) {
            return Flux.empty();
        }

        return redeliver(consumerRecord)
            .doOnError(ex -> handleException("Redelivery failed for record [" + consumerRecord + "] with Kafka reactive consumer [" + info.methodForTopic(topic) + "]: " + error.getMessage(), ex, consumerRecords, consumerRecord));
    }

    @SuppressWarnings({ "rawtypes", "unchecked" })
    private Mono<RecordMetadata> redeliver(ConsumerRecord<?, ?> consumerRecord) {
        final Object key = consumerRecord.key();
        final Object value = consumerRecord.value();

        if (key == null || value == null) {
            return Mono.empty();
        }

        LOG.debug("Attempting redelivery of record [{}] following error", consumerRecord);

        final Producer<?, ?> kafkaProducer = kafkaConsumerProcessor.getProducer(
            producerClientId(),
            key.getClass(),
            value.getClass()
        );

        final ProducerRecord producerRecord = new ProducerRecord(consumerRecord.topic(), consumerRecord.partition(), key, value, consumerRecord.headers());

        LOG.trace("Sending record: {} for producer: {} {}", producerRecord, kafkaProducer, info.producerTransactionalId);
        return Mono.create(emitter -> kafkaProducer.send(producerRecord, new MonoCallback(emitter)));
    }

    protected void delayRetry(int currentRetryCount, Set<TopicPartition> partitions) {
        // Decide how long should we wait to retry this batch again
        final Duration retryDelay = info.errorStrategy.computeRetryDelay(info.retryDelay,
            currentRetryCount);
        if (retryDelay != null) {
            delayRetry(retryDelay, partitions);
        }
    }

    protected void delayRetry(Duration retryDelay, Set<TopicPartition> partitions) {
        if (retryDelay != null) {
            pause(partitions);
            kafkaConsumerProcessor.scheduleTask(retryDelay, () -> resume(partitions));
        }
    }

    protected boolean shouldRetryException(Throwable e, @Nullable ConsumerRecords<?, ?> consumerRecords, @Nullable ConsumerRecord<?, ?> consumerRecord) {
        if (info.errorStrategy.isConditionalRetry()) {
            return kafkaConsumerProcessor.shouldRetryMessage(consumerBean, wrapExceptionInKafkaListenerException(String.valueOf(e.getMessage()), e, consumerRecords, consumerRecord)) ||
                info.exceptionTypes.stream().anyMatch(e.getClass()::equals);
        }

        return info.exceptionTypes.isEmpty() ||
            info.exceptionTypes.stream().anyMatch(e.getClass()::equals);
    }

    protected PartitionRetryState getPartitionRetryState(TopicPartition tp, long currentOffset) {
        Map<TopicPartition, PartitionRetryState> retries = topicPartitionRetries;
        if (retries == null) {
            throw new IllegalStateException("Partition retry state is not available when retry is disabled");
        }
        final PartitionRetryState retryState = retries
            .computeIfAbsent(tp, x -> new PartitionRetryState());
        if (retryState.currentRetryOffset != currentOffset) {
            retryState.currentRetryOffset = currentOffset;
            retryState.currentRetryCount = 1;
        } else {
            retryState.currentRetryCount++;
        }
        return retryState;
    }

    protected boolean retryTopicNotDue(ConsumerRecord<?, ?> consumerRecord) {
        if (info.nonBlockingRetryTopics == null || !info.nonBlockingRetryTopics.isRetryTopic(consumerRecord.topic())) {
            return false;
        }
        Instant due = retryTopicDueTimestamp(consumerRecord);
        if (due == null) {
            return false;
        }
        Instant now = Instant.now();
        if (!due.isAfter(now)) {
            return false;
        }
        TopicPartition topicPartition = new TopicPartition(consumerRecord.topic(), consumerRecord.partition());
        kafkaConsumer.seek(topicPartition, consumerRecord.offset());
        delayRetry(Duration.between(now, due), Collections.singleton(topicPartition));
        return true;
    }

    protected void handleException(Throwable e, @Nullable ConsumerRecords<?, ?> consumerRecords,
        @Nullable ConsumerRecord<?, ?> consumerRecord) {
        handleException(String.valueOf(e.getMessage()), e, consumerRecords, consumerRecord);
    }

    protected void publishToDlq(Throwable e, @Nullable ConsumerRecords<?, ?> consumerRecords,
        @Nullable ConsumerRecord<?, ?> consumerRecord) {
        if (info.dlq == null) {
            return;
        }
        if (info.errorStrategy != io.micronaut.configuration.kafka.annotation.ErrorStrategyValue.LOG_AND_RESUME_AT_NEXT_RECORD &&
            !info.errorStrategy.isRetryTopic()) {
            return;
        }
        if (consumerRecord != null) {
            publishConsumerRecordToDlq(consumerRecord, e);
        } else if (consumerRecords != null) {
            for (ConsumerRecord<?, ?> failedRecord : consumerRecords) {
                publishConsumerRecordToDlq(failedRecord, e);
            }
        }
    }

    private void handleException(String message, Throwable e, @Nullable ConsumerRecords<?, ?> consumerRecords, @Nullable ConsumerRecord<?, ?> consumerRecord) {
        kafkaConsumerProcessor.handleException(consumerBean,
            wrapExceptionInKafkaListenerException(message, e, consumerRecords, consumerRecord));
    }

    @SuppressWarnings({ "rawtypes", "unchecked" })
    private void publishConsumerRecordToDlq(ConsumerRecord<?, ?> consumerRecord, Throwable error) {
        final Object key = consumerRecord.key();
        final Object value = consumerRecord.value();
        final Producer<?, ?> kafkaProducer = kafkaConsumerProcessor.getProducer(
            producerClientId(),
            (Class<?>) (key != null ? key.getClass() : byte[].class),
            (Class<?>) (value != null ? value.getClass() : byte[].class)
        );
        final Headers headers = new RecordHeaders(consumerRecord.headers());
        populateFailureHeaders(headers, consumerRecord, error, shouldPreserveOriginalHeaders(consumerRecord));
        final Long timestamp = consumerRecord.timestamp() >= 0 ? consumerRecord.timestamp() : null;
        final ProducerRecord producerRecord = new ProducerRecord(info.dlq, null, timestamp, key, value, headers);
        final long dlqPublishTimeoutSeconds = DLQ_PUBLISH_TIMEOUT.toSeconds();
        try {
            kafkaProducer.send(producerRecord).get(dlqPublishTimeoutSeconds, TimeUnit.SECONDS);
        } catch (TimeoutException dlqError) {
            LOG.error(
                "Timed out publishing record [topic={}, partition={}, offset={}, headers={}] to DLQ [{}] after {} s",
                consumerRecord.topic(),
                consumerRecord.partition(),
                consumerRecord.offset(),
                consumerRecord.headers().toArray().length,
                info.dlq,
                dlqPublishTimeoutSeconds,
                dlqError
            );
        } catch (InterruptedException dlqError) {
            Thread.currentThread().interrupt();
            LOG.error(
                "Error publishing record [topic={}, partition={}, offset={}, headers={}] to DLQ [{}]: {}",
                consumerRecord.topic(),
                consumerRecord.partition(),
                consumerRecord.offset(),
                consumerRecord.headers().toArray().length,
                info.dlq,
                dlqError.getMessage(),
                dlqError
            );
        } catch (Exception dlqError) {
            LOG.error(
                "Error publishing record [topic={}, partition={}, offset={}, headers={}] to DLQ [{}]: {}",
                consumerRecord.topic(),
                consumerRecord.partition(),
                consumerRecord.offset(),
                consumerRecord.headers().toArray().length,
                info.dlq,
                dlqError.getMessage(),
                dlqError
            );
        }
    }

    protected boolean publishToRetryTopic(ConsumerRecord<?, ?> consumerRecord, Throwable error, NonBlockingRetryTopics.RetryDispatch retryDispatch) {
        final Object key = consumerRecord.key();
        final Object value = consumerRecord.value();
        final Producer<?, ?> kafkaProducer = kafkaConsumerProcessor.getProducer(
            Optional.ofNullable(info.producerClientId).orElse(info.groupId),
            (Class<?>) (key != null ? key.getClass() : byte[].class),
            (Class<?>) (value != null ? value.getClass() : byte[].class)
        );
        final Headers headers = new RecordHeaders(consumerRecord.headers());
        populateFailureHeaders(headers, consumerRecord, error, shouldPreserveOriginalHeaders(consumerRecord));
        addDlqHeader(headers, RETRY_TOPIC_ATTEMPT_HEADER, Integer.toString(retryDispatch.attempt()));
        addDlqHeader(headers, RETRY_TOPIC_DUE_TIMESTAMP_HEADER, Long.toString(Instant.now().plus(retryDispatch.delay()).toEpochMilli()));
        final Long timestamp = consumerRecord.timestamp() >= 0 ? consumerRecord.timestamp() : null;
        final ProducerRecord producerRecord = new ProducerRecord(retryDispatch.retryTopic(), null, timestamp, key, value, headers);
        try {
            kafkaProducer.send(producerRecord).get(DLQ_PUBLISH_TIMEOUT.toSeconds(), TimeUnit.SECONDS);
            return true;
        } catch (InterruptedException publishError) {
            Thread.currentThread().interrupt();
            LOG.error(
                "Error publishing record [topic={}, partition={}, offset={}] to retry topic [{}]: {}",
                consumerRecord.topic(),
                consumerRecord.partition(),
                consumerRecord.offset(),
                retryDispatch.retryTopic(),
                publishError.getMessage(),
                publishError
            );
            return false;
        } catch (Exception publishError) {
            LOG.error(
                "Error publishing record [topic={}, partition={}, offset={}] to retry topic [{}]: {}",
                consumerRecord.topic(),
                consumerRecord.partition(),
                consumerRecord.offset(),
                retryDispatch.retryTopic(),
                publishError.getMessage(),
                publishError
            );
            return false;
        }
    }

    protected Duration retryTopicPublishRetryDelay() {
        return RETRY_TOPIC_PUBLISH_RETRY_DELAY;
    }

    @Nullable
    private static Instant retryTopicDueTimestamp(ConsumerRecord<?, ?> consumerRecord) {
        Header header = consumerRecord.headers().lastHeader(RETRY_TOPIC_DUE_TIMESTAMP_HEADER);
        if (header == null || header.value() == null) {
            return null;
        }
        try {
            return Instant.ofEpochMilli(Long.parseLong(new String(header.value(), StandardCharsets.UTF_8)));
        } catch (NumberFormatException e) {
            return null;
        }
    }

    private void populateFailureHeaders(Headers headers, ConsumerRecord<?, ?> consumerRecord, Throwable error, boolean preserveOriginalHeaders) {
        addDlqHeader(headers, DLQ_EXCEPTION_CLASS_HEADER, error.getClass().getName());
        addDlqHeader(headers, DLQ_EXCEPTION_MESSAGE_HEADER, error.getMessage());
        addDlqHeader(headers, DLQ_ORIGINAL_TOPIC_HEADER, originalHeaderValue(consumerRecord, DLQ_ORIGINAL_TOPIC_HEADER, consumerRecord.topic(), preserveOriginalHeaders));
        addDlqHeader(headers, DLQ_ORIGINAL_PARTITION_HEADER, originalHeaderValue(consumerRecord, DLQ_ORIGINAL_PARTITION_HEADER, Integer.toString(consumerRecord.partition()), preserveOriginalHeaders));
        addDlqHeader(headers, DLQ_ORIGINAL_OFFSET_HEADER, originalHeaderValue(consumerRecord, DLQ_ORIGINAL_OFFSET_HEADER, Long.toString(consumerRecord.offset()), preserveOriginalHeaders));
    }

    private boolean shouldPreserveOriginalHeaders(ConsumerRecord<?, ?> consumerRecord) {
        return info.nonBlockingRetryTopics != null && info.nonBlockingRetryTopics.isRetryTopic(consumerRecord.topic());
    }

    private static String originalHeaderValue(ConsumerRecord<?, ?> consumerRecord, String name, String fallback, boolean preserveOriginalHeaders) {
        if (!preserveOriginalHeaders) {
            return fallback;
        }
        Header header = consumerRecord.headers().lastHeader(name);
        if (header == null || header.value() == null) {
            return fallback;
        }
        return new String(header.value(), StandardCharsets.UTF_8);
    }

    private static void addDlqHeader(Headers headers, String name, @Nullable String value) {
        headers.remove(name);
        if (value != null) {
            headers.add(new RecordHeader(name, value.getBytes(StandardCharsets.UTF_8)));
        }
    }

    private KafkaListenerException wrapExceptionInKafkaListenerException(String message, Throwable e, @Nullable ConsumerRecords<?, ?> consumerRecords, @Nullable ConsumerRecord<?, ?> consumerRecord) {
        return new KafkaListenerException(message, e, consumerBean, kafkaConsumer, consumerRecords, consumerRecord, info.cooperativeStickyAssignmentStrategy);
    }

    private OffsetCommitCallback resolveCommitCallback() {
        return (offsets, exception) -> {
            if (consumerBean instanceof OffsetCommitCallback occ) {
                occ.onComplete(offsets, exception);
            } else if (exception != null) {
                OffsetCommitExceptionLogger.log(LOG, info.cooperativeStickyAssignmentStrategy,
                    "Error asynchronously committing Kafka offsets [{}]: {}", exception, offsets, String.valueOf(exception.getMessage()));
            }
        };
    }

    private String producerClientId() {
        return Optional.ofNullable(info.producerClientId).orElseGet(() -> info.groupId == null ? "" : info.groupId);
    }

    private static String clientKeyId(@Nullable String id) {
        return id == null ? "" : id;
    }

    @SuppressWarnings({ "rawtypes", "unchecked" })
    private static ProducerRecord createFromMessage(String topic, KafkaMessage<?, ?> message) {
        return new ProducerRecord(
            Optional.ofNullable(message.getTopic()).orElse(topic),
            message.getPartition(),
            message.getTimestamp(),
            message.getKey(),
            message.getBody(),
            Optional.ofNullable(message.getHeaders()).map(ConsumerState::convertHeaders).orElse(null)
        );
    }

    private static List<RecordHeader> convertHeaders(Map<String, Object> headers) {
        return headers.entrySet().stream()
            .map(e -> new RecordHeader(e.getKey(), e.getValue().toString().getBytes(StandardCharsets.UTF_8)))
            .toList();
    }

    /**
     * What is sent to the destinations of a listener.
     *
     * @param value    The value that the listener returned, or what was read of it if it can be read once
     * @param messages The messages, if it is an iterable of them
     */
    private record Outgoing(Object value, @Nullable List<Object> messages) {

        /**
         * @return The type to find the serializer by. What is written of a message is its body, which can be of any type:
         * a serializer of the messages, or of the iterable they are in, is of no use for it.
         */
        Class<?> type() {
            return messages != null || value instanceof KafkaMessage ? Object.class : value.getClass();
        }
    }
}
