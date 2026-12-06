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

import io.micronaut.configuration.kafka.config.KafkaDefaultConfiguration;
import io.micronaut.context.condition.Condition;
import io.micronaut.context.condition.ConditionContext;
import io.micronaut.context.env.DevelopmentMode;
import io.micronaut.core.annotation.Internal;
import io.micronaut.core.annotation.Introspected;

/**
 * Whether the admin client is built from the {@link KafkaDefaultConfiguration} bean: outside development mode, and in
 * development mode when {@link RetainedAdminClientCondition} does not match.
 *
 * @author graemerocher
 * @since 6.4.0
 */
@Internal
@Introspected
public final class EffectiveAdminClientCondition implements Condition {

    @Override
    public boolean matches(ConditionContext context) {
        if (!DevelopmentMode.isEnabled(context)) {
            return true;
        }
        if (RetainedAdminClientCondition.notRetainable(context.getBeanContext()) == null) {
            context.fail("Development mode builds the admin client from the retained Kafka configuration");
            return false;
        }
        return true;
    }
}
