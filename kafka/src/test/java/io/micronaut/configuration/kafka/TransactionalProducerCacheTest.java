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

import io.micronaut.configuration.kafka.annotation.KafkaClient;
import io.micronaut.configuration.kafka.config.DefaultKafkaProducerConfiguration;
import io.micronaut.context.ApplicationContext;
import io.micronaut.context.annotation.Property;
import io.micronaut.context.annotation.Replaces;
import io.micronaut.context.annotation.Requires;
import io.micronaut.context.event.BeanCreatedEvent;
import io.micronaut.context.event.BeanCreatedEventListener;
import io.micronaut.core.type.Argument;
import jakarta.inject.Singleton;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.serialization.Serializer;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

class TransactionalProducerCacheTest {

    private final ApplicationContext context = ApplicationContext.run(Map.of(
        "kafka.producers.configured.transactional.id", "configured-tx",
        "spec.name", "TransactionalProducerCacheTest"
    ));
    private final TransactionalProducerRegistry registry = context.getBean(TransactionalProducerRegistry.class);
    private final List<Object> createdIds = context.getBean(MockProducerFactory.class).transactionalIds;

    @AfterEach
    void close() {
        context.close();
    }

    @Test
    void eachTransactionalIdHasItsOwnProducer() {
        Producer<String, String> first = transactionalProducer("client", "tx-1");
        Producer<String, String> second = transactionalProducer("client", "tx-2");

        assertNotSame(first, second);
        assertEquals(List.of("tx-1", "tx-2"), createdIds);
        first.beginTransaction();
        assertDoesNotThrow(second::beginTransaction);
    }

    @Test
    void eachTransactionalIdHasItsOwnProducerWithoutAClientId() {
        // the listeners that set only a producerTransactionalId
        assertNotSame(transactionalProducer(null, "tx-1"), transactionalProducer(null, "tx-2"));
        assertEquals(List.of("tx-1", "tx-2"), createdIds);
    }

    @Test
    void theSameTransactionalIdHasTheCachedProducer() {
        Producer<String, String> producer = transactionalProducer("client", "tx-1");
        transactionalProducer("client", "tx-2");

        assertSame(producer, transactionalProducer("client", "tx-1"));
        assertEquals(2, createdIds.size());
    }

    @Test
    void closingAProducerKeepsTheOnesWithOtherTransactionalIds() {
        Producer<String, String> first = transactionalProducer("client", "tx-1");
        Producer<String, String> second = transactionalProducer("client", "tx-2");

        registry.close(first);

        assertSame(second, transactionalProducer("client", "tx-2"));
        assertNotSame(first, transactionalProducer("client", "tx-1"));
    }

    @Test
    void injectedProducersAreSeparatedByTransactionalId() {
        InjectedProducers injected = context.getBean(InjectedProducers.class);

        assertNotSame(injected.first, injected.second);
        assertSame(injected.first, injected.firstAgain);
        assertSame(injected.first, injected.firstByProperty);
        assertSame(injected.first, transactionalProducer("client", "tx-1"));
        assertEquals(List.of("tx-1", "tx-2"), createdIds);
    }

    @Test
    void aConfiguredTransactionalIdHasOneProducer() {
        // the configuration has precedence, so two producers would fence each other
        assertSame(transactionalProducer("configured", "tx-1"), transactionalProducer("configured", "tx-2"));
        assertEquals(List.of("configured-tx"), createdIds);
    }

    @Test
    void anIdOfThePropertiesHasPrecedenceOverTheConfigurationInAnyOrder() {
        Producer<String, String> configured = transactionalProducer("configured", "tx-1");
        InjectedWithProperties injected = context.getBean(InjectedWithProperties.class);

        assertNotSame(configured, injected.first);
        assertSame(configured, transactionalProducer("configured", "tx-1"));
        assertSame(configured, transactionalProducer("configured", "tx-2"));
        assertEquals(List.of("configured-tx", "tx-1", "tx-2"), createdIds);
    }

    @Test
    void producersWithoutManagedTransactionsAreSeparatedByTheIdOfTheProperties() {
        InjectedWithoutTransactionalId injected = context.getBean(InjectedWithoutTransactionalId.class);

        assertNotSame(injected.first, injected.second);
        assertSame(injected.first, injected.firstAgain);
        assertEquals(List.of("tx-1", "tx-2"), createdIds);
        assertFalse(((MockProducer<String, String>) injected.first).transactionInitialized());
    }

    @Test
    void producersWithoutManagedTransactionsShareTheConfiguredId() {
        InjectedWithConfiguredId injected = context.getBean(InjectedWithConfiguredId.class);

        assertSame(injected.configured, injected.byProperty);
        assertSame(injected.configured, context.getBean(ProducerRegistry.class).getProducer("configured", Argument.STRING, Argument.STRING));
        assertNotSame(injected.configured, injected.other);
        assertEquals(List.of("configured-tx", "tx-1"), createdIds);
    }

    @Test
    void idsThatAreTheSameForKafkaHaveOneProducer() {
        // Kafka trims the id
        assertSame(transactionalProducer("client", "tx-1"), transactionalProducer("client", "tx-1 "));
        assertEquals(List.of("tx-1"), createdIds);
    }

    @Test
    void aCachedProducerIsFoundWithoutCreatingConfigurationBeans() {
        AtomicInteger configurations = context.getBean(ConfigurationCounter.class).created;
        transactionalProducer("client", "tx-1");
        transactionalProducer("configured", "tx-1");
        int created = configurations.get();
        assertNotEquals(0, created);

        transactionalProducer("client", "tx-1");
        transactionalProducer("configured", "tx-1");
        // not known yet, and the configured id applies to all requests
        transactionalProducer("configured", "tx-2");

        assertEquals(created, configurations.get());
    }

    @Test
    void theConfigurationIsReadAgainAfterAProducerIsClosed() {
        registry.close(transactionalProducer("client", "tx-1"));
        context.getBean(ConfigurationCounter.class).transactionalId = "added-tx";

        assertSame(transactionalProducer("client", "tx-1"), transactionalProducer("client", "tx-2"));
        assertEquals(List.of("tx-1", "added-tx"), createdIds);
    }

    @Test
    void aChangedConfigurationIsUsedForNewProducers() {
        Producer<String, String> first = transactionalProducer("client", "tx-1");
        context.getBean(ConfigurationCounter.class).transactionalId = "added-tx";

        assertSame(transactionalProducer("client", "tx-2"), transactionalProducer("client", "tx-3"));
        registry.close(transactionalProducer("other", "tx-4"));
        assertSame(first, transactionalProducer("client", "tx-1"));
        assertEquals(List.of("tx-1", "added-tx", "added-tx"), createdIds);
    }

    @Test
    void theConfigurationIsReadAgainAfterAProducerFailsToInitialize() {
        MockProducerFactory factory = context.getBean(MockProducerFactory.class);
        factory.initFailure = new KafkaException("init failed");
        assertThrows(KafkaException.class, () -> transactionalProducer("client", "tx-1"));
        factory.initFailure = null;
        context.getBean(ConfigurationCounter.class).transactionalId = "added-tx";

        assertSame(transactionalProducer("client", "tx-1"), transactionalProducer("client", "tx-2"));
        assertEquals(List.of("tx-1", "added-tx"), createdIds);
    }

    @Test
    void closingAProducerRemovesItForAllRequestedIds() {
        Producer<String, String> closed = transactionalProducer("configured", "tx-1");
        assertSame(closed, transactionalProducer("configured", "tx-2"));

        registry.close(closed);

        Producer<String, String> next = transactionalProducer("configured", "tx-1");
        assertNotSame(closed, next);
        assertSame(next, transactionalProducer("configured", "tx-2"));
        assertSame(next, transactionalProducer("configured", "configured-tx"));
    }

    private Producer<String, String> transactionalProducer(String clientId, String transactionalId) {
        return registry.getTransactionalProducer(clientId, transactionalId, Argument.STRING, Argument.STRING);
    }

    @Requires(property = "spec.name", value = "TransactionalProducerCacheTest")
    @Singleton
    static class InjectedProducers {
        final Producer<String, String> first;
        final Producer<String, String> second;
        final Producer<String, String> firstAgain;
        final Producer<String, String> firstByProperty;

        InjectedProducers(@KafkaClient(id = "client", transactionalId = "tx-1") Producer<String, String> first,
                          @KafkaClient(id = "client", transactionalId = "tx-2") Producer<String, String> second,
                          @KafkaClient(id = "client", transactionalId = "tx-1") Producer<String, String> firstAgain,
                          @KafkaClient(id = "client", transactionalId = "tx-3",
                              properties = @Property(name = "transactional.id", value = "tx-1")) Producer<String, String> firstByProperty) {
            this.first = first;
            this.second = second;
            this.firstAgain = firstAgain;
            this.firstByProperty = firstByProperty;
        }
    }

    @Requires(property = "spec.name", value = "TransactionalProducerCacheTest")
    @Singleton
    static class InjectedWithProperties {
        final Producer<String, String> first;
        final Producer<String, String> second;

        InjectedWithProperties(@KafkaClient(id = "configured", transactionalId = "tx",
                                   properties = @Property(name = "transactional.id", value = "tx-1")) Producer<String, String> first,
                               @KafkaClient(id = "configured", transactionalId = "tx",
                                   properties = @Property(name = "transactional.id", value = "tx-2")) Producer<String, String> second) {
            this.first = first;
            this.second = second;
        }
    }

    @Requires(property = "spec.name", value = "TransactionalProducerCacheTest")
    @Singleton
    static class InjectedWithoutTransactionalId {
        final Producer<String, String> first;
        final Producer<String, String> second;
        final Producer<String, String> firstAgain;

        InjectedWithoutTransactionalId(@KafkaClient(id = "client", properties = @Property(name = "transactional.id", value = "tx-1")) Producer<String, String> first,
                                       @KafkaClient(id = "client", properties = @Property(name = "transactional.id", value = "tx-2")) Producer<String, String> second,
                                       @KafkaClient(id = "client", properties = @Property(name = "transactional.id", value = "tx-1")) Producer<String, String> firstAgain) {
            this.first = first;
            this.second = second;
            this.firstAgain = firstAgain;
        }
    }

    @Requires(property = "spec.name", value = "TransactionalProducerCacheTest")
    @Singleton
    static class InjectedWithConfiguredId {
        final Producer<String, String> configured;
        final Producer<String, String> byProperty;
        final Producer<String, String> other;

        InjectedWithConfiguredId(@KafkaClient("configured") Producer<String, String> configured,
                                 @KafkaClient(id = "configured", properties = @Property(name = "transactional.id", value = "configured-tx")) Producer<String, String> byProperty,
                                 @KafkaClient(id = "configured", properties = @Property(name = "transactional.id", value = "tx-1")) Producer<String, String> other) {
            this.configured = configured;
            this.byProperty = byProperty;
            this.other = other;
        }
    }

    @Requires(property = "spec.name", value = "TransactionalProducerCacheTest")
    @Singleton
    static class ConfigurationCounter implements BeanCreatedEventListener<DefaultKafkaProducerConfiguration<?, ?>> {
        final AtomicInteger created = new AtomicInteger();
        @Nullable String transactionalId;

        @Override
        public DefaultKafkaProducerConfiguration<?, ?> onCreated(BeanCreatedEvent<DefaultKafkaProducerConfiguration<?, ?>> event) {
            created.incrementAndGet();
            if (transactionalId != null) {
                event.getBean().getConfig().put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, transactionalId);
            }
            return event.getBean();
        }
    }

    @Requires(property = "spec.name", value = "TransactionalProducerCacheTest")
    @Singleton
    @Replaces(DefaultProducerFactory.class)
    static class MockProducerFactory implements ProducerFactory {
        final List<Object> transactionalIds = new ArrayList<>();
        @Nullable KafkaException initFailure;

        @Override
        public <K, V> Producer<K, V> createProducer(Properties config, Serializer<K> ks, Serializer<V> vs) {
            transactionalIds.add(config.get(ProducerConfig.TRANSACTIONAL_ID_CONFIG));
            MockProducer<K, V> producer = new MockProducer<>(true, null, ks, vs);
            producer.initTransactionException = initFailure;
            return producer;
        }
    }
}
