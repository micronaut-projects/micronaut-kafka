/*
 * Copyright 2017-2020 original authors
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

import io.micronaut.configuration.kafka.annotation.OffsetStrategy;
import io.micronaut.configuration.kafka.event.KafkaConsumerRegistrarReloadedEvent;
import io.micronaut.configuration.kafka.exceptions.KafkaListenerExceptionHandler;
import io.micronaut.core.annotation.Experimental;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.util.Map;
import java.util.function.Consumer;

/**
 * Starts preconfigured Kafka consumers in the managed listener poll loop.
 *
 * @since 6.4.0
 */
@Experimental
@NullMarked
public interface ConsumerRegistrar {

    /**
     * Subscribes a fresh consumer to one topic and starts polling. Configure the group ID
     * on the consumer and enable Kafka auto-commit only for {@link OffsetStrategy#AUTO}.
     * If the callback throws, the exception handler is invoked and processing continues
     * with the next record in the poll. The failed record is not retried.
     * <p>On success the framework owns the consumer and closes it at shutdown. If registration
     * fails, the caller remains responsible for closing it. Listen for
     * {@link KafkaConsumerRegistrarReloadedEvent} to register a fresh consumer after
     * a development reload replaces the registrar.</p>
     *
     * @param id Unique identifier in {@link ConsumerRegistry}
     * @param consumer Consumer with a configured group, not already in use
     * @param topic Topic to subscribe to
     * @param offsetStrategy Commit policy, excluding SEND_TO_TRANSACTION
     * @param listener Synchronous callback invoked on the polling thread
     * @param exceptionHandler Local exception handler, or null for the application handler
     * @param <K> Key type
     * @param <V> Value type
     * @throws IllegalArgumentException If the ID is in use or the ID or topic is blank
     * @throws IllegalStateException If the registrar is shutting down or no polling worker is available within one second
     * @since 6.4.0
     */
    default <K, V> void register(String id, org.apache.kafka.clients.consumer.Consumer<K, V> consumer,
                                 String topic, OffsetStrategy offsetStrategy, Consumer<ConsumerRecord<K, V>> listener,
                                 @Nullable KafkaListenerExceptionHandler exceptionHandler) {
        register(id, consumer, Map.of(), topic, offsetStrategy, listener, exceptionHandler);
    }

    /**
     * Registers a consumer with the same ownership and polling rules as
     * {@link #register(String, org.apache.kafka.clients.consumer.Consumer, String, OffsetStrategy, Consumer, KafkaListenerExceptionHandler)}.
     * The registrar reads only {@code partition.assignment.strategy} for commit error handling.
     * It does not reconfigure the consumer or retain the configuration.
     *
     * @param id Unique identifier in {@link ConsumerRegistry}
     * @param consumer Fresh consumer with a configured group
     * @param configuration Configuration used to create the consumer
     * @param topic Topic to subscribe to
     * @param offsetStrategy Commit policy, excluding SEND_TO_TRANSACTION
     * @param listener Synchronous callback invoked on the polling thread
     * @param exceptionHandler Local exception handler, or null for the application handler
     * @param <K> Key type
     * @param <V> Value type
     * @throws IllegalArgumentException If the ID is in use or the ID or topic is blank
     * @throws IllegalStateException If the registrar is shutting down or no polling worker is available within one second
     * @since 6.4.0
     */
    <K, V> void register(String id, org.apache.kafka.clients.consumer.Consumer<K, V> consumer,
                         Map<?, ?> configuration, String topic, OffsetStrategy offsetStrategy,
                         Consumer<ConsumerRecord<K, V>> listener, @Nullable KafkaListenerExceptionHandler exceptionHandler);
}
