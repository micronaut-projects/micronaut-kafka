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
import io.micronaut.core.annotation.Nullable;
import io.micronaut.core.type.Argument;
import io.micronaut.core.type.ReturnType;

import java.lang.reflect.ParameterizedType;
import java.lang.reflect.Type;
import java.lang.reflect.TypeVariable;
import java.lang.reflect.WildcardType;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.CompletionStage;

/**
 * The type of what a listener results in, which an asynchronous one returns as a {@link CompletionStage}.
 */
@Internal
final class ListenerResultType {

    private ListenerResultType() {
    }

    /**
     * A subtype of {@link CompletionStage} can have type variables of its own, or none, so what it says of the one of
     * the stage is followed.
     *
     * @param returnType The return type of a listener
     * @return The type of its result, which for an asynchronous one is what the stage completes with. It is
     * {@link Object} if the return type doesn't tell.
     */
    @SuppressWarnings("java:S1452")
    static Argument<?> of(ReturnType<?> returnType) {
        return returnType.isAsync() ? variableOf(CompletionStage.class, returnType.asArgument()) : returnType.asArgument();
    }

    /**
     * @param iterable The type of an {@link Iterable}
     * @return The type of its elements. It is {@link Object} if the type doesn't tell.
     */
    @SuppressWarnings("java:S1452")
    static Argument<?> elementOf(Argument<?> iterable) {
        return variableOf(Iterable.class, iterable);
    }

    /**
     * @param declaring A type with one type variable
     * @param subtype   A subtype of it
     * @return What the subtype says of the type variable
     */
    private static Argument<?> variableOf(Class<?> declaring, Argument<?> subtype) {
        Class<?> type = subtype.getType();
        Map<String, Argument<?>> variables = subtype.getTypeVariables();
        while (type != declaring) {
            final Type supertype = supertype(type, declaring);
            if (supertype instanceof ParameterizedType parameterized) {
                type = (Class<?>) parameterized.getRawType();
                variables = typeVariables(parameterized, variables);
            } else if (supertype instanceof Class<?> plain) {
                type = plain;
                variables = Map.of();
            } else {
                return Argument.OBJECT_ARGUMENT;
            }
        }
        final Argument<?> result = variables.get(declaring.getTypeParameters()[0].getName());
        return result == null ? Argument.OBJECT_ARGUMENT : result;
    }

    @Nullable
    private static Type supertype(Class<?> type, Class<?> declaring) {
        final Class<?> superclass = type.getSuperclass();
        if (superclass != null && declaring.isAssignableFrom(superclass)) {
            return type.getGenericSuperclass();
        }
        for (Type implemented : type.getGenericInterfaces()) {
            final Type raw = implemented instanceof ParameterizedType parameterized ? parameterized.getRawType() : implemented;
            if (raw instanceof Class<?> known && declaring.isAssignableFrom(known)) {
                return implemented;
            }
        }
        return null;
    }

    private static Map<String, Argument<?>> typeVariables(ParameterizedType type, Map<String, Argument<?>> variables) {
        final TypeVariable<?>[] names = ((Class<?>) type.getRawType()).getTypeParameters();
        final Type[] arguments = type.getActualTypeArguments();
        final Map<String, Argument<?>> declared = new LinkedHashMap<>();
        for (int i = 0; i < names.length; i++) {
            final Argument<?> argument = argument(arguments[i], variables);
            declared.put(names[i].getName(), Argument.of(argument.getType(), names[i].getName(), argument.getTypeParameters()));
        }
        return declared;
    }

    private static Argument<?> argument(Type type, Map<String, Argument<?>> variables) {
        if (type instanceof Class<?> known) {
            return Argument.of(known);
        }
        if (type instanceof ParameterizedType parameterized) {
            return Argument.of((Class<?>) parameterized.getRawType(), typeVariables(parameterized, variables).values().toArray(Argument.ZERO_ARGUMENTS));
        }
        if (type instanceof WildcardType wildcard) {
            return argument(wildcard.getUpperBounds()[0], variables);
        }
        if (type instanceof TypeVariable<?> variable) {
            final Argument<?> argument = variables.get(variable.getName());
            return argument == null ? Argument.OBJECT_ARGUMENT : argument;
        }
        // an array of a generic type, which holds no messages one by one
        return Argument.OBJECT_ARGUMENT;
    }
}
