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
package io.micronaut.configuration.kafka.admin;

import io.micronaut.configuration.kafka.config.AbstractKafkaConfiguration;
import io.micronaut.configuration.kafka.config.KafkaDefaultConfiguration;
import io.micronaut.configuration.kafka.config.RetainedKafkaConfiguration;
import io.micronaut.context.annotation.Bean;
import io.micronaut.context.annotation.Factory;
import io.micronaut.context.annotation.Requires;
import io.micronaut.context.annotation.Retain;
import io.micronaut.context.env.DevelopmentActive;
import io.micronaut.core.util.StringUtils;
import org.apache.kafka.clients.admin.AdminClient;

import jakarta.inject.Singleton;

/**
 * Creates the Kafka {@link org.apache.kafka.clients.admin.AdminClient}.
 *
 * <p>Micronaut Kafka looks up the admin client as an {@link org.apache.kafka.clients.admin.Admin} bean,
 * for topic creation, the health indicator and consumer group deletion. To use another {@code Admin}
 * implementation, such as the Oracle OKafka admin client, replace this bean or set
 * {@code kafka.admin.enabled=false}. Registering a second {@code Admin} bean next to this one makes
 * those lookups fail with a {@link io.micronaut.context.exceptions.NonUniqueBeanException}.</p>
 *
 * @author Graeme Rocher
 * @since 1.0
 */
@Factory
@Requires(beans = KafkaDefaultConfiguration.class)
@Requires(property = AbstractKafkaConfiguration.PREFIX + ".admin.enabled", notEquals = StringUtils.FALSE, defaultValue = StringUtils.TRUE)
public class AdminClientFactory {

    /**
     * Creates the admin client from the configuration the consumers and producers use: outside development mode, and in
     * development mode when something may change that configuration, as {@link EffectiveAdminClientCondition} tells.
     *
     * @param configuration The configuration to use.
     * @return The admin client
     */
    @Bean(preDestroy = "close")
    @Singleton
    @Requires(condition = EffectiveAdminClientCondition.class)
    AdminClient adminClient(KafkaDefaultConfiguration configuration) {
        return AdminClient.create(configuration.getConfig());
    }

    /**
     * Creates the admin client in development mode, where it is retained across a restart, with its connections, until
     * a change under {@code kafka} releases it. It is built from a configuration of its own, as development mode refuses
     * to retain a bean whose configuration received the environment, as {@link KafkaDefaultConfiguration} does. That
     * configuration holds the values under {@code kafka} as they are configured, so it is used only while nothing may
     * change the {@link KafkaDefaultConfiguration} bean, as {@link RetainedAdminClientCondition} tells.
     *
     * @param configuration The values under {@code kafka}, which the admin client copies
     * @return The admin client
     */
    @Bean(preDestroy = "close")
    @Singleton
    @DevelopmentActive
    @Requires(beans = RetainedKafkaConfiguration.class)
    @Requires(condition = RetainedAdminClientCondition.class)
    @Retain(invalidatedBy = AbstractKafkaConfiguration.PREFIX)
    AdminClient retainedAdminClient(RetainedKafkaConfiguration configuration) {
        return AdminClient.create(configuration.getConfig());
    }

}
