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
package io.micronaut.configuration.kafka.admin;

import io.micronaut.configuration.kafka.config.AbstractKafkaConfiguration;
import io.micronaut.configuration.kafka.config.KafkaDefaultConfiguration;
import io.micronaut.configuration.kafka.config.RetainedKafkaConfiguration;
import io.micronaut.context.ApplicationContext;
import io.micronaut.context.BeanContext;
import io.micronaut.context.condition.Condition;
import io.micronaut.context.condition.ConditionContext;
import io.micronaut.context.env.DevelopmentMode;
import io.micronaut.context.event.BeanCreatedEventListener;
import io.micronaut.core.annotation.Internal;
import io.micronaut.core.annotation.Introspected;
import io.micronaut.core.type.Argument;
import io.micronaut.inject.BeanDefinition;
import org.jspecify.annotations.Nullable;

import java.util.List;

/**
 * Whether development mode builds the admin client from the {@link RetainedKafkaConfiguration} and retains it across a
 * restart. That configuration holds the values under {@code kafka} as they are configured: it is the configuration the
 * consumers and producers use only while nothing changes the {@link KafkaDefaultConfiguration} bean. A
 * {@link BeanCreatedEventListener} of that bean, or of any type it is assignable to, {@code Object} and interfaces
 * included, or a bean or factory method that replaces it, may give it other values, such as other bootstrap servers; the
 * admin client is then built from that bean, as outside development mode, and not retained, as it is when the values
 * the retained configuration received differ from those that bean is built from, such as when a converter of the
 * application gives a value under {@code kafka} another string than the shared conversion service does, or a property
 * source supplies a map for {@code kafka} as a whole. No {@code BeanInitializedEventListener} receives that bean, as
 * it has no initialization step.
 *
 * @author graemerocher
 * @since 6.4.0
 */
@Internal
@Introspected
public final class RetainedAdminClientCondition implements Condition {

    @Override
    public boolean matches(ConditionContext context) {
        if (!DevelopmentMode.isEnabled(context)) {
            context.fail("Development mode is not enabled");
            return false;
        }
        String reason = notRetainable(context.getBeanContext());
        if (reason != null) {
            context.fail(reason);
            return false;
        }
        return true;
    }

    /**
     * Why the admin client cannot be built from the retained configuration, if it cannot.
     *
     * @param beanContext The context
     * @return The reason, or {@code null} when it can
     */
    static @Nullable String notRetainable(BeanContext beanContext) {
        if (beanContext.getBeanDefinitions(RetainedKafkaConfiguration.class).isEmpty()) {
            return "There is no retained Kafka configuration";
        }
        if (beanContext instanceof ApplicationContext applicationContext) {
            String reason = notBoundAsConfigured(applicationContext);
            if (reason != null) {
                return reason;
            }
        }
        for (BeanDefinition<KafkaDefaultConfiguration> definition : beanContext.getBeanDefinitions(KafkaDefaultConfiguration.class)) {
            // a subclass, or the product of a factory method, whatever type the method declares: the declaring type of the
            // class itself is the class
            Class<?> declaringType = definition.getDeclaringType().orElse(definition.getBeanType());
            if (definition.getBeanType() != KafkaDefaultConfiguration.class || declaringType != KafkaDefaultConfiguration.class) {
                return declaringType.getName() + " replaces the Kafka configuration";
            }
        }
        Argument<BeanCreatedEventListener> listenerType = Argument.of(BeanCreatedEventListener.class);
        for (BeanDefinition<BeanCreatedEventListener> listener : beanContext.getBeanDefinitions(listenerType)) {
            // the context delivers a bean to the listeners of every type it is assignable to, Object and interfaces
            // included, and takes a listener without a type argument as a listener of Object; a bean only indexed
            // as a listener, without implementing it, receives nothing
            if (!listener.isCandidateBean(listenerType)) {
                continue;
            }
            List<Argument<?>> typeArguments = listener.getTypeArguments(BeanCreatedEventListener.class);
            Class<?> target = typeArguments.isEmpty() ? Object.class : typeArguments.get(typeArguments.size() - 1).getType();
            if (target.isAssignableFrom(KafkaDefaultConfiguration.class)) {
                return listener.getBeanType().getName() + " may change the Kafka configuration";
            }
        }
        return null;
    }

    /**
     * Why the values the retained configuration received are not those the Kafka configuration bean is built from, if
     * they are not: it receives them as they were bound, which a map supplied for {@code kafka} as a whole gives as it
     * is, not flattened, and converts them with the shared conversion service, without the converters of the
     * application.
     *
     * @param applicationContext The context
     * @return The reason, or {@code null} when they are the same
     */
    private static @Nullable String notBoundAsConfigured(ApplicationContext applicationContext) {
        RetainedKafkaConfiguration retained = applicationContext.findBean(RetainedKafkaConfiguration.class).orElse(null);
        if (retained == null) {
            return "There is no retained Kafka configuration";
        }
        if (!retained.holdsWhatIsConfigured(applicationContext.getEnvironment())) {
            return "The values bound under " + AbstractKafkaConfiguration.PREFIX
                + " are not those the Kafka configuration bean is built from, as when a converter of the application changes one or a map is supplied for "
                + AbstractKafkaConfiguration.PREFIX + " as a whole";
        }
        return null;
    }
}
