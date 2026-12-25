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

import io.micronaut.core.annotation.Internal;
import org.apache.kafka.common.errors.InterruptException;
import org.jspecify.annotations.Nullable;

import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;

/**
 * The results of listener methods, which an asynchronous one returns as a {@link CompletionStage}.
 *
 * @since 6.4.0
 */
@Internal
final class ListenerResults {

    private ListenerResults() {
    }

    /**
     * Waits for the result of an asynchronous listener on the poll thread, so that offsets are committed, and the next
     * records handled, only once the listener is done. A stage that fails throws its exception, as the listener would.
     *
     * @param result The value that the listener returned
     * @return What its stage completed with, or the value itself if it is not a stage
     */
    @SuppressWarnings("java:S2142") // the constructor of InterruptException interrupts the thread again
    static @Nullable Object await(@Nullable Object result) {
        if (!(result instanceof CompletionStage<?> stage)) {
            return result;
        }
        try {
            return stage.toCompletableFuture().get();
        } catch (InterruptedException e) {
            throw new InterruptException(e);
        } catch (ExecutionException e) {
            throw ListenerResults.<RuntimeException>unchecked(e.getCause());
        }
    }

    @SuppressWarnings("unchecked")
    private static <T extends Throwable> T unchecked(Throwable failure) throws T {
        throw (T) failure;
    }
}
