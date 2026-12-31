/*
 * Copyright 2017-2023 original authors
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
package io.micronaut.configuration.kafka.event;

import io.micronaut.configuration.kafka.ConsumerRegistrar;
import io.micronaut.core.annotation.Experimental;
import org.jspecify.annotations.NullMarked;

import java.util.Set;

/**
 * Published after a development reload replaces a registrar with runtime consumers.
 * Owners can use {@link #getSource()} to register fresh consumers for the IDs they own.
 *
 * @since 6.4.0
 */
@Experimental
@NullMarked
public final class KafkaConsumerRegistrarReloadedEvent extends AbstractKafkaApplicationEvent<ConsumerRegistrar> {
    private final Set<String> consumerIds;

    /**
     * @param registrar The replacement registrar
     * @param consumerIds IDs of the programmatic consumers stopped by this reload
     * @since 6.4.0
     */
    public KafkaConsumerRegistrarReloadedEvent(ConsumerRegistrar registrar, Set<String> consumerIds) {
        super(registrar);
        this.consumerIds = Set.copyOf(consumerIds);
    }

    /**
     * @return The IDs of the programmatic consumers stopped by this reload
     * @since 6.4.0
     */
    public Set<String> getConsumerIds() {
        return consumerIds;
    }
}
