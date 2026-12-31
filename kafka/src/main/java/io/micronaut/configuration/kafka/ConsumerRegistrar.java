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
import io.micronaut.core.util.ArgumentUtils;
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
     * @param context The consumer and its registration settings
     * @param <K> Key type
     * @param <V> Value type
     * @throws IllegalArgumentException If the ID is in use
     * @throws IllegalStateException If the registrar is shutting down or no polling worker is available within one second
     * @since 6.4.0
     */
    <K, V> void register(RegistrationContext<K, V> context);

    /**
     * Settings for a single runtime consumer registration.
     *
     * @param <K> Key type
     * @param <V> Value type
     * @param id Unique identifier in {@link ConsumerRegistry}
     * @param consumer Fresh consumer with a configured group
     * @param topic Topic to subscribe to
     * @param offsetStrategy Commit policy, excluding {@link OffsetStrategy#SEND_TO_TRANSACTION}
     * @param listener Synchronous callback invoked on the polling thread
     * @param configuration Consumer configuration used to identify the partition assignment strategy
     * @param exceptionHandler Local exception handler, or null for the application handler
     * @since 6.4.0
     */
    @Experimental
    record RegistrationContext<K, V>(
        String id,
        org.apache.kafka.clients.consumer.Consumer<K, V> consumer,
        String topic,
        OffsetStrategy offsetStrategy,
        Consumer<ConsumerRecord<K, V>> listener,
        Map<?, ?> configuration,
        @Nullable KafkaListenerExceptionHandler exceptionHandler
    ) {
        /**
         * Creates a registration with explicit settings.
         *
         * @param id Unique identifier in {@link ConsumerRegistry}
         * @param consumer Fresh consumer with a configured group
         * @param topic Topic to subscribe to
         * @param offsetStrategy Commit policy
         * @param listener Synchronous callback invoked on the polling thread
         * @param configuration Configuration used to create the consumer
         * @param exceptionHandler Local exception handler, or null for the application handler
         * @throws IllegalArgumentException If the ID or topic is blank
         * @since 6.4.0
         */
        public RegistrationContext {
            ArgumentUtils.requireNonNull("consumer", consumer);
            ArgumentUtils.requireNonNull("offsetStrategy", offsetStrategy);
            ArgumentUtils.requireNonNull("listener", listener);
            ArgumentUtils.requireNonNull("configuration", configuration);
            if (id.isBlank() || topic.isBlank()) {
                throw new IllegalArgumentException("Consumer ID and topic must be non-blank");
            }
        }

        /**
         * Creates a registration using the application exception handler and no configuration hints.
         *
         * @param id Unique identifier in {@link ConsumerRegistry}
         * @param consumer Fresh consumer with a configured group
         * @param topic Topic to subscribe to
         * @param offsetStrategy Commit policy
         * @param listener Synchronous callback invoked on the polling thread
         * @since 6.4.0
         */
        public RegistrationContext(String id, org.apache.kafka.clients.consumer.Consumer<K, V> consumer,
                                   String topic, OffsetStrategy offsetStrategy, Consumer<ConsumerRecord<K, V>> listener) {
            this(id, consumer, topic, offsetStrategy, listener, Map.of(), null);
        }

        /**
         * Supplies the configuration used to create the consumer. The registrar reads only
         * {@code partition.assignment.strategy} for commit error handling and does not reconfigure the consumer.
         *
         * @param configuration Consumer configuration
         * @return A copy with the supplied configuration
         * @since 6.4.0
         */
        public RegistrationContext<K, V> withConfiguration(Map<?, ?> configuration) {
            return new RegistrationContext<>(id, consumer, topic, offsetStrategy, listener, configuration, exceptionHandler);
        }

        /**
         * Sets a local handler for listener failures.
         *
         * @param exceptionHandler Local handler, or null for the application handler
         * @return A copy with the supplied exception handler
         * @since 6.4.0
         */
        public RegistrationContext<K, V> withExceptionHandler(@Nullable KafkaListenerExceptionHandler exceptionHandler) {
            return new RegistrationContext<>(id, consumer, topic, offsetStrategy, listener, configuration, exceptionHandler);
        }

        @Override
        public String toString() {
            // Consumer configuration can contain credentials.
            return "RegistrationContext[id=" + id + ", topic=" + topic + ", offsetStrategy=" + offsetStrategy + "]";
        }
    }
}
