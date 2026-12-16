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

import io.micronaut.configuration.kafka.KafkaAcknowledgement;
import io.micronaut.configuration.kafka.KafkaConsumerProcessingObserver;
import io.micronaut.configuration.kafka.annotation.ErrorStrategyValue;
import io.micronaut.configuration.kafka.annotation.OffsetStrategy;
import io.micronaut.configuration.kafka.exceptions.KafkaListenerException;
import io.micronaut.configuration.kafka.exceptions.OffsetCommitExceptionLogger;
import io.micronaut.configuration.kafka.seek.KafkaSeekOperations;
import io.micronaut.configuration.kafka.seek.KafkaSeeker;
import io.micronaut.core.annotation.Internal;
import io.micronaut.core.async.publisher.Publishers;
import io.micronaut.core.bind.DefaultExecutableBinder;
import io.micronaut.core.bind.ExecutableBinder;
import io.micronaut.core.type.Argument;
import io.micronaut.inject.ExecutableMethod;
import org.apache.kafka.clients.consumer.CommitFailedException;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.consumer.OffsetCommitCallback;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.RecordDeserializationException;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.jspecify.annotations.Nullable;
import reactor.core.publisher.Flux;

import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;
import java.util.function.Supplier;

/**
 * The internal state of the consumer in single mode.
 *
 * @author Guillermo Calvo
 * @since 5.3
 */
@Internal
final class ConsumerStateSingle extends ConsumerState {

    /**
     * In-flight processing observations. A consumer in single mode processes at most one record of a
     * partition at a time, so there is at most one entry per partition. The entry survives across
     * application retries of the same record (blocking retries re-poll the same offset) and remembers an
     * opt-out as a {@code null} handle. Only populated when a {@link KafkaConsumerProcessingObserver} bean
     * is present and only accessed on the poll thread.
     */
    private final Map<TopicPartition, ObservedRecord> processingObservations = new HashMap<>();

    /**
     * The terminal outcome decided for the record being handled, reported once its attempt has ended.
     */
    @Nullable
    private PendingOutcome pendingOutcome;

    /**
     * The last failure to publish a listener result. Atomic because a producer callback can report it
     * from a producer thread.
     */
    private final AtomicReference<@Nullable SendToFailure> sendToFailure = new AtomicReference<>();

    ConsumerStateSingle(KafkaConsumerProcessor kafkaConsumerProcessor, ConsumerInfo info, Consumer<?, ?> consumer, Object consumerBean) {
        super(kafkaConsumerProcessor, info, consumer, consumerBean);
    }

    @Override
    @Nullable
    protected Map<TopicPartition, OffsetAndMetadata> getCurrentOffsets() {
        return info.trackPartitions ? new HashMap<>() : null;
    }

    @Override
    protected @Nullable ConsumerRecords<?, ?> pollRecords(@Nullable Map<TopicPartition, OffsetAndMetadata> currentOffsets) {
        // Deserialization errors can happen while polling
        try {
            return kafkaConsumer.poll(info.pollTimeout);
        } catch (RecordDeserializationException ex) {
            // Try to honor the configured error strategy
            if (LOG.isTraceEnabled()) {
                LOG.trace("Kafka consumer [{}] failed to deserialize value while polling", info.logMethod(ex.topicPartition().topic()), ex);
            }
            // By default, seek past the record to continue consumption
            kafkaConsumer.seek(ex.topicPartition(), ex.offset() + 1);
            // The error strategy and the exception handler can still decide what to do about this record
            final ConsumerRecord<?, ?> failedRecord = makeConsumerRecord(ex);
            final ConsumerRecord<?, ?> observedRecord = makeObservedRecord(ex);
            beginProcessingObservation(observedRecord);
            final Object attempt = beginProcessingAttempt(observedRecord);
            try {
                resolveWithErrorStrategy(null, failedRecord, ex);
            } finally {
                endProcessingAttempt(attempt);
                completeProcessingObservation();
            }
            // By now, it's been decided whether this record should be retried and the exception may have been handled
            return null;
        }
    }

    @Override
    protected void processRecords(ConsumerRecords<?, ?> consumerRecords,
        @Nullable Map<TopicPartition, OffsetAndMetadata> currentOffsets) {
        final Iterator<? extends ConsumerRecord<?, ?>> iterator = consumerRecords.iterator();
        while (iterator.hasNext()) {
            final ConsumerRecord<?, ?> consumerRecord = iterator.next();
            final String topic = consumerRecord.topic();
            logRecord(topic, consumerRecord);
            if (retryTopicNotDue(consumerRecord)) {
                resetTheFollowingPartitions(consumerRecord, iterator);
                failed = true;
                return;
            }
            trackCurrentOffset(consumerRecord, currentOffsets);
            if (withKafkaScope(() -> processRecord(topic, consumerRecords, currentOffsets, iterator, consumerRecord))) {
                return;
            }
        }
        failed = false;
    }

    private void logRecord(String topic, ConsumerRecord<?, ?> consumerRecord) {
        if (LOG.isTraceEnabled()) {
            LOG.trace("Kafka consumer [{}] received record: {}", info.logMethod(topic), consumerRecord);
        }
    }

    private void trackCurrentOffset(ConsumerRecord<?, ?> consumerRecord,
        @Nullable Map<TopicPartition, OffsetAndMetadata> currentOffsets) {
        if (!info.trackPartitions) {
            return;
        }
        if (currentOffsets == null) {
            return;
        }
        currentOffsets.put(getTopicPartition(consumerRecord), new OffsetAndMetadata(consumerRecord.offset() + 1, null));
    }

    @Nullable
    private KafkaSeekOperations bindRecordArguments(String topic,
        @Nullable Map<TopicPartition, OffsetAndMetadata> currentOffsets) {
        final Argument<?> seekArgument = info.seekArg(topic);
        final KafkaSeekOperations seek = seekArgument == null ? null : KafkaSeekOperations.newInstance();
        if (seekArgument != null) {
            boundArguments.put(seekArgument, seek);
        }
        if (currentOffsets != null) {
            Optional.ofNullable(info.ackArg(topic))
                .ifPresent(argument -> boundArguments.put(argument, (KafkaAcknowledgement) () -> kafkaConsumer.commitSync(currentOffsets)));
        }
        Optional.ofNullable(info.consumerArg(topic)).ifPresent(argument -> boundArguments.put(argument, kafkaConsumer));
        return seek;
    }

    private boolean processRecord(String topic,
        ConsumerRecords<?, ?> consumerRecords,
        @Nullable Map<TopicPartition, OffsetAndMetadata> currentOffsets,
        Iterator<? extends ConsumerRecord<?, ?>> iterator,
        ConsumerRecord<?, ?> consumerRecord) {
        ConsumerRecord<?, ?> interceptedConsumerRecord = null;
        KafkaSeekOperations seek = null;
        boolean attemptStarted = false;
        Object attempt = null;
        try {
            interceptedConsumerRecord = kafkaConsumerProcessor.interceptRecord(info, consumerRecord);
            seek = bindRecordArguments(topic, currentOffsets);
            if (interceptedConsumerRecord != null) {
                beginProcessingObservation(interceptedConsumerRecord);
                attempt = beginProcessingAttempt(interceptedConsumerRecord);
                attemptStarted = true;
                sendToFailure.set(null);
                process(topic, interceptedConsumerRecord, consumerRecords);
                succeedProcessingObservation(interceptedConsumerRecord);
            } else {
                // Interceptors run on every attempt, so this can skip a record that an earlier attempt failed
                abandonProcessingObservation(consumerRecord);
            }
        } catch (Exception e) {
            final ConsumerRecord<?, ?> errorRecord = interceptedConsumerRecord != null ? interceptedConsumerRecord : consumerRecord;
            if (!attemptStarted) {
                // The interceptor or the argument binding failed before the listener was reached
                beginProcessingObservation(errorRecord);
                attempt = beginProcessingAttempt(errorRecord);
            }
            if (handleRecordFailure(consumerRecords, iterator, errorRecord, e)) {
                return true;
            }
        } finally {
            // Failure handling stays inside the attempt so that it can be correlated with the observation.
            // It does not include the retry delay, which only pauses the partition and schedules its resume.
            endProcessingAttempt(attempt);
            completeProcessingObservation();
        }
        if (currentOffsets != null) {
            commitOffsets(consumerRecords, consumerRecord, currentOffsets);
        }
        performDeferredSeek(seek);
        return false;
    }

    private boolean handleRecordFailure(ConsumerRecords<?, ?> consumerRecords,
        Iterator<? extends ConsumerRecord<?, ?>> iterator,
        ConsumerRecord<?, ?> consumerRecord,
        Exception e) {
        if (!resolveWithErrorStrategy(consumerRecords, consumerRecord, e)) {
            return false;
        }
        resetTheFollowingPartitions(consumerRecord, iterator);
        failed = true;
        return true;
    }

    private void commitOffsets(ConsumerRecords<?, ?> consumerRecords,
        ConsumerRecord<?, ?> consumerRecord,
        Map<TopicPartition, OffsetAndMetadata> currentOffsets) {
        if (info.offsetStrategy == OffsetStrategy.SYNC_PER_RECORD) {
            commitSync(consumerRecords, consumerRecord, currentOffsets);
        } else if (info.offsetStrategy == OffsetStrategy.ASYNC_PER_RECORD) {
            kafkaConsumer.commitAsync(currentOffsets, this::resolveCommitCallback);
        }
    }

    private void performDeferredSeek(@Nullable KafkaSeekOperations seek) {
        if (seek != null) {
            // Performs seek operations that were deferred by the user
            final KafkaSeeker seeker = KafkaSeeker.newInstance(kafkaConsumer);
            seek.forEach(seeker::perform);
        }
    }

    private void process(String topic,
        ConsumerRecord<?, ?> consumerRecord,
        ConsumerRecords<?, ?> consumerRecords) {
        final ExecutableMethod<Object, ?> method = info.methodForTopic(topic);
        if (method.isSuspend()) {
            Argument<?> lastArgument = method.getArguments()[method.getArguments().length - 1];
            boundArguments.put(lastArgument, null);
        }
        final ExecutableBinder<ConsumerRecord<?, ?>> executableBinder = new DefaultExecutableBinder<>(boundArguments);
        final Object result = executableBinder.bind(method, kafkaConsumerProcessor.getBinderRegistry(), consumerRecord).invoke(consumerBean);
        if (result != null) {
            final boolean isPublisher = Publishers.isConvertibleToPublisher(result);
            final Flux<?> publisher = isPublisher ? kafkaConsumerProcessor.convertPublisher(result) : Flux.just(result);
            handleResultFlux(consumerRecords, consumerRecord, topic, publisher, isPublisher || info.isBlocking(topic));
        }
    }

    @SuppressWarnings("java:S1874") // ErrorStrategyValue.NONE is deprecated
    private boolean resolveWithErrorStrategy(@Nullable ConsumerRecords<?, ?> consumerRecords,
        ConsumerRecord<?, ?> consumerRecord, Throwable e) {
        if (info.nonBlockingRetryTopics != null) {
            NonBlockingRetryTopics.RetryDispatch retryDispatch = shouldRetryException(e, consumerRecords, consumerRecord)
                ? info.nonBlockingRetryTopics.nextRetry(consumerRecord.topic())
                : null;
            if (retryDispatch != null) {
                if (publishToRetryTopic(consumerRecord, e, retryDispatch)) {
                    if (info.shouldHandleAllExceptions) {
                        handleException(e, consumerRecords, consumerRecord);
                    }
                    // Handing the record off to a separate retry topic is the terminal outcome of the
                    // source record's delivery; the retry record begins its own observation when consumed.
                    failProcessingObservation(consumerRecord, e);
                    return false;
                }
                retryAfterPublishFailure(consumerRecord);
                return true;
            }
        }
        if (info.errorStrategy.isRetry()) {
            final TopicPartition topicPartition = getTopicPartition(consumerRecord);
            final boolean retryable = shouldRetryException(e, consumerRecords, consumerRecord);
            if (retryable && scheduleRetry(consumerRecords, consumerRecord, e, topicPartition)) {
                return true;
            }
            // We will NOT retry this record anymore
            if (topicPartitionRetries != null) {
                topicPartitionRetries.remove(topicPartition);
            }
            if (retryable && stopOnExhaustedRetry(consumerRecords, consumerRecord, e, topicPartition)) {
                return true;
            }
        }
        boolean published;
        try {
            published = publishToDlq(e, consumerRecords, consumerRecord);
        } catch (RuntimeException dlqError) {
            LOG.error(
                "Error preparing record [topic={}, partition={}, offset={}] for DLQ [{}]: {}",
                consumerRecord.topic(),
                consumerRecord.partition(),
                consumerRecord.offset(),
                info.dlq,
                dlqError.getMessage(),
                dlqError
            );
            published = false;
        }
        if (!published) {
            retryAfterPublishFailure(consumerRecord);
            return true;
        }
        // Skip the failing record after the DLQ publish succeeds or is not needed
        failProcessingObservation(consumerRecord, e);
        handleException(e, consumerRecords, consumerRecord);
        return info.errorStrategy == ErrorStrategyValue.NONE;
    }

    private void retryAfterPublishFailure(ConsumerRecord<?, ?> consumerRecord) {
        final TopicPartition topicPartition = getTopicPartition(consumerRecord);
        kafkaConsumer.seek(topicPartition, consumerRecord.offset());
        delayRetry(retryTopicPublishRetryDelay(), Collections.singleton(topicPartition));
    }

    private boolean scheduleRetry(
        @Nullable ConsumerRecords<?, ?> consumerRecords,
        ConsumerRecord<?, ?> consumerRecord,
        Throwable e,
        TopicPartition topicPartition
    ) {
        if (info.retryCount <= 0) {
            return false;
        }
        // Check how many retries so far
        final int currentRetryCount = getCurrentRetryCount(consumerRecord);
        if (info.retryCount < currentRetryCount) {
            return false;
        }
        // We will retry this batch again next time
        if (info.shouldHandleAllExceptions) {
            handleException(e, consumerRecords, consumerRecord);
        }
        // Move back to the previous position
        kafkaConsumer.seek(topicPartition, consumerRecord.offset());
        // Decide how long should we wait to retry this batch again
        delayRetry(currentRetryCount, Collections.singleton(topicPartition));
        return true;
    }

    private boolean stopOnExhaustedRetry(
        @Nullable ConsumerRecords<?, ?> consumerRecords,
        ConsumerRecord<?, ?> consumerRecord,
        Throwable e,
        TopicPartition topicPartition
    ) {
        if (!info.shouldStopOnExhaustedRetry) {
            return false;
        }
        kafkaConsumer.seek(topicPartition, consumerRecord.offset());
        handleException(e, consumerRecords, consumerRecord);
        // The observation is finished rather than left dangling while the partition stays paused
        failProcessingObservation(consumerRecord, e);
        pause(Collections.singleton(topicPartition));
        return true;
    }

    private void commitSync(ConsumerRecords<?, ?> consumerRecords, ConsumerRecord<?, ?> consumerRecord, Map<TopicPartition, OffsetAndMetadata> currentOffsets) {
        try {
            kafkaConsumer.commitSync(currentOffsets);
        } catch (CommitFailedException e) {
            handleException(e, consumerRecords, consumerRecord);
        }
    }

    private void resolveCommitCallback(Map<TopicPartition, OffsetAndMetadata> offsets, Exception exception) {
        if (consumerBean instanceof OffsetCommitCallback occ) {
            occ.onComplete(offsets, exception);
        } else if (exception != null) {
            OffsetCommitExceptionLogger.log(LOG, info.cooperativeStickyAssignmentStrategy,
                "Error asynchronously committing Kafka offsets [{}]: {}", exception, offsets, String.valueOf(exception.getMessage()));
        }
    }

    private void resetTheFollowingPartitions(ConsumerRecord<?, ?> errorConsumerRecord, Iterator<? extends ConsumerRecord<?, ?>> iterator) {
        Set<TopicPartition> processedPartitions = new HashSet<>();
        processedPartitions.add(getTopicPartition(errorConsumerRecord));
        while (iterator.hasNext()) {
            ConsumerRecord<?, ?> consumerRecord = iterator.next();
            TopicPartition topicPartition = getTopicPartition(consumerRecord);
            if (!processedPartitions.add(topicPartition)) {
                continue;
            }
            kafkaConsumer.seek(topicPartition, consumerRecord.offset());
        }
    }

    private int getCurrentRetryCount(ConsumerRecord<?, ?> consumerRecord) {
        return getPartitionRetryState(getTopicPartition(consumerRecord), consumerRecord.offset()).currentRetryCount;
    }

    private static TopicPartition getTopicPartition(ConsumerRecord<?, ?> consumerRecord) {
        return new TopicPartition(consumerRecord.topic(), consumerRecord.partition());
    }

    private static ConsumerRecord<?, ?> makeConsumerRecord(RecordDeserializationException ex) {
        final TopicPartition tp = ex.topicPartition();
        return new ConsumerRecord<>(tp.topic(), tp.partition(), ex.offset(), null, null);
    }

    private static ConsumerRecord<?, ?> makeObservedRecord(RecordDeserializationException ex) {
        final TopicPartition tp = ex.topicPartition();
        // Exceptions created without the record details have no headers, and a consumer record requires them
        final Headers headers = ex.headers() != null ? ex.headers() : new RecordHeaders();
        return new ConsumerRecord<>(tp.topic(), tp.partition(), ex.offset(), ex.timestamp(), ex.timestampType(),
            ConsumerRecord.NULL_SIZE, ConsumerRecord.NULL_SIZE, null, null, headers, Optional.empty());
    }

    private void beginProcessingObservation(ConsumerRecord<?, ?> consumerRecord) {
        final KafkaConsumerProcessingObserver observer = kafkaConsumerProcessor.getProcessingObserver();
        if (observer == null) {
            return;
        }
        final TopicPartition topicPartition = getTopicPartition(consumerRecord);
        final ObservedRecord observed = processingObservations.get(topicPartition);
        if (observed != null) {
            if (observed.offset() == consumerRecord.offset()) {
                // Reuse the handle (or the opt-out) across application retries of the same record so the
                // observation spans all attempts rather than a single one
                return;
            }
            // The position moved away from the observed record, for example because of a seek or a rebalance
            notifyAbandoned(topicPartition, observed, "the partition moved to offset " + consumerRecord.offset());
        }
        final Object handle = safely(() -> observer.onStart(consumerRecord, info.clientId, info.groupId));
        processingObservations.put(topicPartition, new ObservedRecord(consumerRecord.offset(), handle));
    }

    @Nullable
    private Object beginProcessingAttempt(ConsumerRecord<?, ?> consumerRecord) {
        final KafkaConsumerProcessingObserver observer = kafkaConsumerProcessor.getProcessingObserver();
        if (observer == null) {
            return null;
        }
        final ObservedRecord observed = processingObservations.get(getTopicPartition(consumerRecord));
        if (observed == null || observed.handle() == null) {
            return null;
        }
        return safely(() -> observer.onAttemptStart(observed.handle()));
    }

    private void endProcessingAttempt(@Nullable Object attempt) {
        if (attempt == null) {
            return;
        }
        final KafkaConsumerProcessingObserver observer = kafkaConsumerProcessor.getProcessingObserver();
        if (observer == null) {
            return;
        }
        safelyRun(() -> observer.onAttemptEnd(attempt));
    }

    private void succeedProcessingObservation(ConsumerRecord<?, ?> consumerRecord) {
        final SendToFailure failure = sendToFailure.getAndSet(null);
        final boolean failedToSend = failure != null && failure.partition().equals(getTopicPartition(consumerRecord)) && failure.offset() == consumerRecord.offset();
        setPendingOutcome(consumerRecord, failedToSend ? failure.error() : null);
    }

    private void failProcessingObservation(ConsumerRecord<?, ?> consumerRecord, Throwable error) {
        setPendingOutcome(consumerRecord, error);
    }

    private void setPendingOutcome(ConsumerRecord<?, ?> consumerRecord, @Nullable Throwable error) {
        if (kafkaConsumerProcessor.getProcessingObserver() != null) {
            pendingOutcome = new PendingOutcome(getTopicPartition(consumerRecord), consumerRecord.offset(), error);
        }
    }

    /**
     * Reports the outcome decided for the record, if any. An attempt that scheduled a retry decides none,
     * which keeps its observation open for the next attempt.
     */
    private void completeProcessingObservation() {
        final PendingOutcome outcome = pendingOutcome;
        if (outcome == null) {
            return;
        }
        pendingOutcome = null;
        final ObservedRecord observed = processingObservations.get(outcome.partition());
        if (observed == null || observed.offset() != outcome.offset()) {
            return;
        }
        processingObservations.remove(outcome.partition());
        final Object handle = observed.handle();
        final KafkaConsumerProcessingObserver observer = kafkaConsumerProcessor.getProcessingObserver();
        if (handle == null || observer == null) {
            return;
        }
        final Throwable error = outcome.error();
        if (error == null) {
            safelyRun(() -> observer.onSuccess(handle));
        } else {
            safelyRun(() -> observer.onError(handle, error));
        }
    }

    @Override
    protected void onSendToError(ConsumerRecord<?, ?> consumerRecord, Throwable error) {
        sendToFailure.set(new SendToFailure(getTopicPartition(consumerRecord), consumerRecord.offset(), error));
    }

    @Override
    protected void onAssignmentsRevoked(Set<TopicPartition> revokedPartitions) {
        abandonProcessingObservations(revokedPartitions::contains, "partition was revoked");
    }

    @Override
    protected void onPollLoopExit() {
        abandonProcessingObservations(partition -> true, "consumer stopped");
    }

    private void abandonProcessingObservation(ConsumerRecord<?, ?> consumerRecord) {
        final TopicPartition topicPartition = getTopicPartition(consumerRecord);
        final ObservedRecord observed = processingObservations.remove(topicPartition);
        if (observed != null) {
            notifyAbandoned(topicPartition, observed, "an interceptor skipped the record");
        }
    }

    /**
     * Terminates observations of records this consumer will no longer process, typically ones waiting
     * for a blocking retry, so that they are not left open. Another consumer that is assigned the
     * partition starts its own observation when it processes the record.
     */
    private void abandonProcessingObservations(Predicate<TopicPartition> released, String reason) {
        if (processingObservations.isEmpty()) {
            return;
        }
        final Iterator<Map.Entry<TopicPartition, ObservedRecord>> entries = processingObservations.entrySet().iterator();
        while (entries.hasNext()) {
            final Map.Entry<TopicPartition, ObservedRecord> entry = entries.next();
            if (!released.test(entry.getKey())) {
                continue;
            }
            entries.remove();
            notifyAbandoned(entry.getKey(), entry.getValue(), reason);
        }
    }

    private void notifyAbandoned(TopicPartition topicPartition, ObservedRecord observed, String reason) {
        final Object handle = observed.handle();
        final KafkaConsumerProcessingObserver observer = kafkaConsumerProcessor.getProcessingObserver();
        if (handle == null || observer == null) {
            return;
        }
        final KafkaListenerException error = new KafkaListenerException(
            "Processing of the record was abandoned before completion: " + reason,
            consumerBean, kafkaConsumer, new ConsumerRecord<>(topicPartition.topic(), topicPartition.partition(), observed.offset(), null, null));
        safelyRun(() -> observer.onError(handle, error));
    }

    /**
     * Invokes an observer callback fail-open: any exception is caught and logged so that telemetry
     * never alters Kafka delivery semantics (listener invocation, retries, offset commits, DLQ). Linkage
     * errors are included because the observer ships in a separately versioned module.
     */
    @Nullable
    private static <T> T safely(Supplier<T> callback) {
        try {
            return callback.get();
        } catch (Exception | LinkageError e) {
            LOG.warn("Kafka processing observer threw an exception and was ignored", e);
            return null;
        }
    }

    private static void safelyRun(Runnable callback) {
        safely(() -> {
            callback.run();
            return null;
        });
    }

    private record ObservedRecord(long offset, @Nullable Object handle) {
    }

    private record PendingOutcome(TopicPartition partition, long offset, @Nullable Throwable error) {
    }

    private record SendToFailure(TopicPartition partition, long offset, Throwable error) {
    }
}
