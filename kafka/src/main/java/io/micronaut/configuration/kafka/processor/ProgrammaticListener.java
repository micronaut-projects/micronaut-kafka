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

import io.micronaut.configuration.kafka.exceptions.KafkaListenerExceptionHandler;
import io.micronaut.context.annotation.Executable;
import io.micronaut.context.annotation.Parameter;
import io.micronaut.context.annotation.Prototype;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.jspecify.annotations.Nullable;

import java.util.function.Consumer;

/**
 * Provides compile-time method metadata for callbacks so they use normal record binding.
 *
 * @param <K> Key type
 * @param <V> Value type
 * @param callback Record callback
 * @param handler Optional registration-specific exception handler
 */
@Prototype
record ProgrammaticListener<K, V>(@Parameter Consumer<ConsumerRecord<K, V>> callback,
                                  @Parameter @Nullable KafkaListenerExceptionHandler handler) {
    @Executable
    void receive(ConsumerRecord<K, V> record) {
        callback.accept(record);
    }
}
