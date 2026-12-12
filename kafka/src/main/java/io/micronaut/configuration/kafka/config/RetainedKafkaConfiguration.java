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
package io.micronaut.configuration.kafka.config;

import io.micronaut.context.annotation.Bean;
import io.micronaut.context.annotation.ConfigurationProperties;
import io.micronaut.context.annotation.Property;
import io.micronaut.context.annotation.Requires;
import io.micronaut.context.env.DevelopmentActive;
import io.micronaut.context.env.Environment;
import io.micronaut.core.annotation.Internal;
import io.micronaut.core.convert.ConversionService;
import io.micronaut.core.convert.format.MapFormat;
import io.micronaut.core.util.StringUtils;

import java.util.Map;
import java.util.Properties;

/**
 * The values under {@code kafka} that the admin client retained across a development restart is built from.
 *
 * <p>The client is built from this configuration rather than from {@link KafkaDefaultConfiguration}, which receives the
 * environment: development mode refuses to retain a bean whose configuration holds what is bound to the context. This
 * configuration receives the values as a property, which resolves the keys {@code Environment.getProperties} does, and
 * converts them with the {@link ConversionService#SHARED shared conversion service}, without the converters of the
 * application. A replacement of {@link KafkaDefaultConfiguration}, or a listener that changes it, does not reach it,
 * and the values it holds may differ from those {@link KafkaDefaultConfiguration} is built from, as
 * {@link #holdsWhatIsConfigured(Environment)} tells, such as when a converter of the application gives a value under
 * {@code kafka} another string, or when a property source supplies a map for {@code kafka} as a whole, which the property
 * resolves to as it is. Development mode then builds the admin client from that bean instead and does not retain it, as
 * {@link io.micronaut.configuration.kafka.admin.RetainedAdminClientCondition} tells. It is only exposed under its own
 * type, so that nothing that asks for a Kafka configuration sees it.</p>
 *
 * @author graemerocher
 * @since 6.4.0
 */
@Internal
@DevelopmentActive
@Requires(property = AbstractKafkaConfiguration.PREFIX)
@Requires(property = AbstractKafkaConfiguration.PREFIX + ".enabled", notEquals = StringUtils.FALSE)
@ConfigurationProperties(AbstractKafkaConfiguration.PREFIX)
@Bean(typed = RetainedKafkaConfiguration.class)
public final class RetainedKafkaConfiguration {

    private final Properties config;

    /**
     * @param values The values under {@code kafka}
     */
    RetainedKafkaConfiguration(@Property(name = AbstractKafkaConfiguration.PREFIX)
                               @MapFormat(transformation = MapFormat.MapTransformation.FLAT)
                               Map<String, Object> values) {
        this.config = KafkaDefaultConfiguration.defaultProperties(ConversionService.SHARED, values);
    }

    /**
     * Whether this configuration holds the Kafka properties {@link KafkaDefaultConfiguration} is built from: those of
     * the values {@code Environment.getProperties} gives under {@code kafka}, converted by the conversion service of the
     * environment, with the converters of the application.
     *
     * @param environment The environment
     * @return {@code true} when both hold the same Kafka properties
     */
    public boolean holdsWhatIsConfigured(Environment environment) {
        return config.equals(KafkaDefaultConfiguration.resolveDefaultConfiguration(environment));
    }

    /**
     * @return The Kafka properties
     */
    public Properties getConfig() {
        return config;
    }
}
