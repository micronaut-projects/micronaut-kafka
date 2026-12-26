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

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Properties;
import java.util.concurrent.ConcurrentHashMap;

import io.micronaut.configuration.kafka.annotation.KafkaClient;
import io.micronaut.configuration.kafka.config.AbstractKafkaProducerConfiguration;
import io.micronaut.configuration.kafka.config.DefaultKafkaProducerConfiguration;
import io.micronaut.configuration.kafka.serde.SerdeRegistry;
import io.micronaut.context.BeanContext;
import io.micronaut.context.annotation.Any;
import io.micronaut.context.annotation.Bean;
import io.micronaut.context.annotation.Factory;
import io.micronaut.context.annotation.Parameter;
import io.micronaut.context.exceptions.ConfigurationException;
import io.micronaut.core.annotation.AnnotationMetadata;
import io.micronaut.core.reflect.InstantiationUtils;
import org.jspecify.annotations.Nullable;
import io.micronaut.core.naming.NameUtils;
import io.micronaut.core.type.Argument;
import io.micronaut.core.util.CollectionUtils;
import io.micronaut.core.util.StringUtils;
import io.micronaut.inject.ArgumentInjectionPoint;
import io.micronaut.inject.FieldInjectionPoint;
import io.micronaut.inject.InjectionPoint;
import io.micronaut.inject.qualifiers.Qualifiers;
import jakarta.annotation.PreDestroy;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.Serializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A registry class for Kafka {@link org.apache.kafka.clients.producer.Producer} instances.
 *
 * @author Graeme Rocher
 * @since 1.0
 */
@Factory
public class KafkaProducerFactory implements ProducerRegistry, TransactionalProducerRegistry {
    private static final Logger LOG = LoggerFactory.getLogger(KafkaProducerFactory.class);
    private static final String TRANSACTIONAL_ID = "transactionalId";
    private final Map<ClientKey, Producer> clients = new ConcurrentHashMap<>();
    // The producers by requested transactional id, or without an id if the configuration sets it for all requests
    private final Map<ClientKey, Producer> requestedClients = new ConcurrentHashMap<>();
    private final BeanContext beanContext;
    private final SerdeRegistry serdeRegistry;
    private final ProducerFactory producerFactory;

    /**
     * Default constructor.
     * @param beanContext The bean context
     * @param serdeRegistry The serde registry
     * @param producerFactory The producer factory
     */
    public KafkaProducerFactory(
        BeanContext beanContext,
        SerdeRegistry serdeRegistry,
        ProducerFactory producerFactory
    ) {
        this.beanContext = beanContext;
        this.serdeRegistry = serdeRegistry;
        this.producerFactory = producerFactory;
    }

    /**
     * Creates a new {@link KafkaProducer} for the given configuration.
     *
     * @param injectionPoint The injection point used to create the bean
     * @param producerConfiguration An optional producer configuration
     * @param <K> The key type
     * @param <V> The value type
     * @return The consumer
     */
    @Bean
    @Any
    public <K, V> Producer<K, V> getProducer(
            @Nullable InjectionPoint<KafkaProducer<K, V>> injectionPoint,
            @Nullable @Parameter AbstractKafkaProducerConfiguration<K, V> producerConfiguration) {
        if (injectionPoint == null) {
            if (producerConfiguration != null) {
                Optional<Serializer<K>> keySerializer = producerConfiguration.getKeySerializer();
                Optional<Serializer<V>> valueSerializer = producerConfiguration.getValueSerializer();

                Properties config = producerConfiguration.getConfig();
                if (keySerializer.isPresent() && valueSerializer.isPresent()) {
                    Serializer<K> ks = keySerializer.get();
                    Serializer<V> vs = valueSerializer.get();
                    return producerFactory.createProducer(config, ks, vs);
                } else if (keySerializer.isPresent() || valueSerializer.isPresent()) {
                    throw new ConfigurationException("Both the [keySerializer] and [valueSerializer] must be set when setting either");
                } else {
                    return producerFactory.createProducer(config, null, null);
                }
            } else {
                throw new ConfigurationException("No Kafka configuration specified when using direct instantiation");
            }
        }

        Argument<?> argument;
        if (injectionPoint instanceof FieldInjectionPoint) {
            argument = ((FieldInjectionPoint<?, ?>) injectionPoint).asArgument();
        } else if (injectionPoint instanceof ArgumentInjectionPoint) {
            argument = ((ArgumentInjectionPoint<?, ?>) injectionPoint).getArgument();
        } else {
            throw new ConfigurationException("Cannot directly retrieve KafkaProducer instances. Use @Inject or constructor injection");
        }

        Argument<?> k = argument.getTypeVariable("K").orElse(null);
        Argument<?> v = argument.getTypeVariable("V").orElse(null);

        if (k == null || v == null) {
            throw new ConfigurationException("@KafkaClient used on type missing generic argument values for Key and Value: " + injectionPoint);
        }

        AnnotationMetadata annotationMetadata = injectionPoint.getAnnotationMetadata();
        final String id = annotationMetadata.stringValue(KafkaClient.class).orElse(null);

        Map<String, String> properties = new HashMap<>();

        annotationMetadata.findAnnotation(KafkaClient.class)
            .map(ann -> ann.getProperties("properties", "name"))
            .ifPresent(properties::putAll);

        annotationMetadata.getValue(KafkaClient.class, "maxBlock", Duration.class)
            .ifPresent(duration -> properties.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, String.valueOf(duration.toMillis())));

        int acks = annotationMetadata.intValue(KafkaClient.class, "acks").orElse(KafkaClient.Acknowledge.DEFAULT);
        if (acks != KafkaClient.Acknowledge.DEFAULT) {
            String acksValue = acks == -1 ? "all" : String.valueOf(acks);
            properties.put(ProducerConfig.ACKS_CONFIG, acksValue);
        }

        final String transactionalId = annotationMetadata.stringValue(KafkaClient.class, TRANSACTIONAL_ID)
            .filter(StringUtils::isNotEmpty)
            .orElse(null);
        final boolean transactional = transactionalId != null;

        return getKafkaProducer(id, transactionalId, k, v, transactional, properties);
    }

    @SuppressWarnings("unchecked")
    private <T> T getKafkaProducer(@Nullable String id, @Nullable String transactionalId, Argument<?> keyType, Argument<?> valueType, boolean transactional, @Nullable Map<String, String> props) {
        final boolean idFromProperties = props != null && props.containsKey(ProducerConfig.TRANSACTIONAL_ID_CONFIG);
        final String requestedId = trim(idFromProperties ? props.get(ProducerConfig.TRANSACTIONAL_ID_CONFIG) : transactionalId);
        final ClientKey requestedKey = clientKey(id, requestedId, keyType, valueType, transactional);
        final ClientKey configuredKey = clientKey(id, null, keyType, valueType, transactional);
        // Without creating configuration beans, because listeners look up their producer for each message
        Producer<?, ?> producer = idFromProperties ? clients.get(requestedKey) : requestedClients.get(requestedKey);
        if (producer == null && !idFromProperties) {
            producer = requestedClients.get(configuredKey);
        }
        if (producer != null) {
            return (T) producer;
        }

        final AbstractKafkaProducerConfiguration config = findProducerConfig(id);
        final Object configuredId = idFromProperties ? null : config.getConfig().get(ProducerConfig.TRANSACTIONAL_ID_CONFIG);
        final String effectiveId = configuredId == null ? requestedId : trim(configuredId.toString());
        final ClientKey effectiveKey = clientKey(id, effectiveId, keyType, valueType, transactional);
        producer = clients.computeIfAbsent(effectiveKey, key -> transactional
            ? createRecoveringProducer(config, id, effectiveId, keyType, valueType, props)
            // The application initializes the transactions itself if there is an id
            : createConfiguredProducer(config, id, null, keyType, valueType, props));
        if (!idFromProperties && (effectiveId != null || !transactional)) {
            // Not by requested id if the configuration sets it, because there may be any number of those
            addRequestedClient(configuredId == null ? requestedKey : configuredKey, effectiveKey, producer);
        }
        return (T) producer;
    }

    private void addRequestedClient(ClientKey requestedKey, ClientKey effectiveKey, Producer<?, ?> producer) {
        synchronized (clients) {
            // Unless it was closed in the meantime
            if (clients.get(effectiveKey) == producer) {
                requestedClients.put(requestedKey, producer);
            }
        }
    }

    private Producer<?, ?> createRecoveringProducer(AbstractKafkaProducerConfiguration<?, ?> config,
                                                    @Nullable String clientId,
                                                    @Nullable String transactionalId,
                                                    Argument<?> keyType,
                                                    Argument<?> valueType,
                                                    @Nullable Map<String, String> props) {
        Producer<?, ?> recovering = new RecoveringTransactionalProducer<>(
            () -> createConfiguredProducer(config, clientId, transactionalId, keyType, valueType, props),
            transactionalId
        );
        recovering.initTransactions();
        return recovering;
    }

    private static ClientKey clientKey(@Nullable String id, @Nullable String transactionalId, Argument<?> keyType, Argument<?> valueType, boolean transactional) {
        return new ClientKey(clientKeyId(id), keyType.getType(), valueType.getType(), transactional, transactionalId);
    }

    /**
     * Kafka trims the transactional id, so ids that differ only in that are the same.
     */
    private static @Nullable String trim(@Nullable String transactionalId) {
        return transactionalId == null ? null : transactionalId.trim();
    }

    @SuppressWarnings("rawtypes")
    private AbstractKafkaProducerConfiguration findProducerConfig(@Nullable String id) {
        final Optional<String> clientId = Optional.ofNullable(id).filter(StringUtils::isNotEmpty);
        return clientId.flatMap(this::findConfigBean)
            .or(() -> clientId.flatMap(this::findHyphenatedConfigBean))
            .orElseGet(this::getDefaultConfigBean);
    }

    @SuppressWarnings({"rawtypes", "unchecked"})
    private Producer<?, ?> createConfiguredProducer(AbstractKafkaProducerConfiguration config,
                                                    @Nullable String clientId,
                                                    @Nullable String transactionalId,
                                                    Argument<?> keyType,
                                                    Argument<?> valueType,
                                                    @Nullable Map<String, String> props) {
        DefaultKafkaProducerConfiguration producerConfiguration = new DefaultKafkaProducerConfiguration(config);
        Properties properties = producerConfiguration.getConfig();

        if (StringUtils.isNotEmpty(transactionalId)) {
            // The id of the cache key: two producers must not have the same id
            properties.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, transactionalId);
            properties.putIfAbsent(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        }

        if (StringUtils.isNotEmpty(clientId)) {
            properties.putIfAbsent(ProducerConfig.CLIENT_ID_CONFIG, clientId);
        }

        if (CollectionUtils.isNotEmpty(props)) {
            properties.putAll(props);
        }

        if (!properties.containsKey(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG)) {
            Serializer<?> keySerializer = recreateSerializer((Serializer<?>) config.getKeySerializer().orElse(null));
            if (keySerializer == null) {
                keySerializer = serdeRegistry.pickSerializer(keyType);
            }
            producerConfiguration.setKeySerializer(keySerializer);
        } else {
            producerConfiguration.setKeySerializer(null);
        }

        if (!properties.containsKey(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG)) {
            Serializer<?> valueSerializer = recreateSerializer((Serializer<?>) config.getValueSerializer().orElse(null));
            if (valueSerializer == null) {
                valueSerializer = serdeRegistry.pickSerializer(valueType);
            }
            producerConfiguration.setValueSerializer(valueSerializer);
        } else {
            producerConfiguration.setValueSerializer(null);
        }

        return beanContext.createBean(Producer.class, producerConfiguration);
    }

    @SuppressWarnings({"rawtypes", "unchecked"})
    private @Nullable Serializer<?> recreateSerializer(@Nullable Serializer<?> serializer) {
        if (serializer == null) {
            return null;
        }
        Class<? extends Serializer> serializerType = serializer.getClass();
        return InstantiationUtils.tryInstantiate(serializerType)
            .orElseThrow(() -> new ConfigurationException("Unable to instantiate Kafka serializer [" + serializerType.getName() + "] for producer recovery"));
    }

    /**
     * Shuts down any existing clients.
     */
    @PreDestroy
    protected void stop() {
        for (Producer producer : clients.values()) {
            try {
                producer.close();
            } catch (Exception e) {
                LOG.warn("Error shutting down Kafka producer: {}", e.getMessage(), e);
            }
        }
        clients.clear();
        requestedClients.clear();
    }

    @Override
    public <K, V> Producer<K, V> getProducer(String id, Argument<K> keyType, Argument<V> valueType) {
        return getKafkaProducer(id, null, keyType, valueType, false, null);
    }

    @Override
    public <K, V> Producer<K, V> getTransactionalProducer(@Nullable String id, String transactionalId, Argument<K> keyType, Argument<V> valueType) {
        return getKafkaProducer(id, transactionalId, keyType, valueType, true, null);
    }

    @Override
    public void close(Producer<?, ?> producer) {
        boolean removed;
        synchronized (clients) {
            removed = clients.values().removeIf(cached -> cached == producer);
            requestedClients.values().removeIf(cached -> cached == producer);
        }
        if (removed) {
            producer.close();
        }
    }

    @SuppressWarnings("rawtypes")
    private Optional<AbstractKafkaProducerConfiguration> findConfigBean(String name) {
        return beanContext.findBean(AbstractKafkaProducerConfiguration.class, Qualifiers.byName(name));
    }

    @SuppressWarnings("rawtypes")
    private Optional<AbstractKafkaProducerConfiguration> findHyphenatedConfigBean(String clientId) {
        if (NameUtils.isValidHyphenatedPropertyName(clientId)) {
            return Optional.empty();
        }
        return findConfigBean(NameUtils.hyphenate(clientId));
    }

    @SuppressWarnings("rawtypes")
    private AbstractKafkaProducerConfiguration getDefaultConfigBean() {
       return beanContext.getBean(AbstractKafkaProducerConfiguration.class);
    }

    private static String clientKeyId(@Nullable String id) {
        return id == null ? "" : id;
    }

    /**
     * key for retrieving built producers.
     *
     * @author Graeme Rocher
     * @since 1.0
     */
    private static final class ClientKey {
        private final String id;
        private final Class<?> keyType;
        private final Class<?> valueType;
        private final boolean transactional;
        private final @Nullable String transactionalId;

        ClientKey(String id, Class<?> keyType, Class<?> valueType, boolean transactional, @Nullable String transactionalId) {
            this.id = id;
            this.keyType = keyType;
            this.valueType = valueType;
            this.transactional = transactional;
            this.transactionalId = transactionalId;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (o == null || getClass() != o.getClass()) {
                return false;
            }
            ClientKey clientKey = (ClientKey) o;
            return Objects.equals(id, clientKey.id) &&
                    Objects.equals(keyType, clientKey.keyType) &&
                    Objects.equals(valueType, clientKey.valueType) &&
                    Objects.equals(transactional, clientKey.transactional) &&
                    Objects.equals(transactionalId, clientKey.transactionalId);
        }

        @Override
        public int hashCode() {
            return Objects.hash(id, keyType, valueType, transactional, transactionalId);
        }
    }

}
