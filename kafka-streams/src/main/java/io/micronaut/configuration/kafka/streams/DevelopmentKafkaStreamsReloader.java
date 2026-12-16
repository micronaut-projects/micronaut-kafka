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
package io.micronaut.configuration.kafka.streams;

import io.micronaut.context.BeanContext;
import io.micronaut.context.BeanDependencyGraph;
import io.micronaut.context.BeanRegistration;
import io.micronaut.context.ConfigurableBeanContext;
import io.micronaut.context.WatchableBeanContext;
import io.micronaut.context.annotation.Context;
import io.micronaut.context.env.DevelopmentActive;
import io.micronaut.context.reload.ClassChangeEvent;
import io.micronaut.context.reload.ReloadStrategy;
import io.micronaut.context.watch.BeanDefinitionChange;
import io.micronaut.context.watch.BeanDefinitionWatcher;
import io.micronaut.context.watch.ClassChangeWatcher;
import io.micronaut.core.annotation.Internal;
import io.micronaut.core.order.Ordered;
import io.micronaut.inject.BeanDefinition;
import org.apache.kafka.streams.CloseOptions;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.kstream.GlobalKTable;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.KTable;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Rebuilds the Kafka Streams in development mode when the code their topology was built from changed. It exists only
 * in development mode, so nothing of it is on the path of a stream.
 *
 * <ul>
 *     <li>A class change applied in place that retires a classloader, or that changes a class declaring a
 *     {@link KStream}, {@link KTable} or {@link GlobalKTable} bean, such as the factory that builds a topology,
 *     rebuilds the streams.</li>
 *     <li>A {@link KStream}, {@link KTable} or {@link GlobalKTable} bean definition registered or removed rebuilds the
 *     streams.</li>
 * </ul>
 *
 * <p>A {@link KafkaStreams} is built once, from a topology its builder cannot build again. A rebuild closes the
 * streams, leaving their consumer groups, then recreates through {@link WatchableBeanContext#recreate(Object)} the
 * {@link KafkaStreamsFactory}, the singletons a topology was built from that a class change touches, such as the
 * factory of a topology bean or a bean it received whose constructor stored a topic name, the stream builders, the
 * topology beans and the streams, in that order, and asks for the streams again, which the context otherwise creates
 * only at startup. The context refuses to recreate a bean that the running application, such as an HTTP server, also
 * received, and the development runtime then restarts the application. The factory closes its streams without
 * leaving their groups: the streams built again with the same application id would otherwise wait for the group to
 * time the old members out, 45 seconds by default, before they get any partition.</p>
 *
 * <p>The beans are recreated with the classloader of the context as the context classloader of the thread, through
 * which the streams load the classes their configuration names. A rebuild that fails is logged as an error: the streams
 * not built again stay closed until the application restarts.</p>
 *
 * <p>A change that restarts the application rebuilds nothing, since the new context builds its own streams; the
 * streams are closed here, leaving their groups, before the context that stops closes them again. A context that
 * does not track bean dependencies recreates nothing, and the streams keep running as they are until a restart.</p>
 *
 * <p>The configuration is not watched: the streams configuration beans require the Kafka configuration bean, which
 * binds all of {@code kafka}, so the development runtime restarts the application for any change under it.</p>
 *
 * <p>The watches run after those of other modules. It holds the context only, never a Kafka Streams bean: a bean
 * that received one is a dependent of it, which recreating it would destroy along with its watches.</p>
 *
 * @author graemerocher
 * @since 6.4.0
 */
@Internal
@Context
@DevelopmentActive
final class DevelopmentKafkaStreamsReloader {

    private static final Logger LOG = LoggerFactory.getLogger(DevelopmentKafkaStreamsReloader.class);

    /**
     * The beans a topology is built from.
     */
    private static final List<Class<?>> TOPOLOGY_TYPES = List.of(KStream.class, KTable.class, GlobalKTable.class);

    /**
     * The beans a rebuild replaces after the factory, in order: the builders, the topology beans and the streams.
     */
    private static final List<Class<?>> REBUILT_TYPES = List.of(ConfiguredStreamBuilder.class, KStream.class, KTable.class, GlobalKTable.class, KafkaStreams.class);

    /**
     * How long a rebuild waits for a stream to close.
     */
    private static final Duration CLOSE_TIMEOUT = Duration.ofSeconds(30);

    private final BeanContext beanContext;

    /**
     * @param beanContext The context, watched when it can be
     */
    @SuppressWarnings("unchecked")
    DevelopmentKafkaStreamsReloader(BeanContext beanContext) {
        this.beanContext = beanContext;
        if (beanContext instanceof WatchableBeanContext watchable) {
            for (Class<?> type : TOPOLOGY_TYPES) {
                watchable.definitions((Class<Object>) type).watch(new TopologyDefinitionsWatcher());
            }
            watchable.classChanges().watch(new ClassWatcher());
        }
    }

    /**
     * Whether the change touches what a topology is built from, as {@link #changedSources(ClassChangeEvent)} tells.
     *
     * @param change The change
     * @return Whether the running topology was built from a class of the change
     */
    private boolean affectsTopology(ClassChangeEvent change) {
        return !changedSources(change).isEmpty();
    }

    /**
     * The definitions a topology is built from that the change touches, as the context was compiled: a topology bean,
     * its declaring factory, and the beans either received, as the dependency graph records them, such as a bean the
     * factory delegates the topology to. {@link ClassChangeEvent#affectsDefinition(BeanDefinition)} tells each, so
     * that a superclass whose inherited method a factory calls counts as well as the factory. A change applied in place
     * cannot change the definitions, so they are those the running topology was built from.
     *
     * @param change The change
     * @return The definitions
     */
    private Set<BeanDefinition<?>> changedSources(ClassChangeEvent change) {
        BeanDependencyGraph graph = beanContext instanceof ConfigurableBeanContext configurable ? configurable.findDependencyGraph().orElse(null) : null;
        Set<BeanDefinition<?>> changed = new LinkedHashSet<>();
        for (Class<?> type : TOPOLOGY_TYPES) {
            for (BeanDefinition<?> definition : beanContext.getBeanDefinitions(type)) {
                addChanged(changed, change, definition, graph);
                Class<?> declaring = definition.getDeclaringType().orElse(null);
                if (declaring != null && graph != null) {
                    for (BeanDefinition<?> factory : beanContext.getBeanDefinitions(declaring)) {
                        addChanged(changed, change, factory, graph);
                    }
                }
            }
        }
        return changed;
    }

    /**
     * Adds a definition, and the definitions it received, as the graph records them, that the change touches.
     */
    private static void addChanged(Set<BeanDefinition<?>> changed, ClassChangeEvent change, BeanDefinition<?> definition, @Nullable BeanDependencyGraph graph) {
        if (change.affectsDefinition(definition)) {
            changed.add(definition);
        }
        if (graph != null) {
            for (BeanDefinition<?> dependency : graph.transitiveDependenciesOf(definition)) {
                if (change.affectsDefinition(dependency)) {
                    changed.add(dependency);
                }
            }
        }
    }

    /**
     * Closes the streams and builds them again on top of new builders and topology beans, and on top of new instances
     * of the beans they were built from that a change built. Nothing is built when the context holds no streams factory.
     *
     * @param reason Why, for the log
     * @param change The class change, if a class change is why
     */
    private void rebuild(String reason, @Nullable ClassChangeEvent change) {
        if (!(beanContext instanceof WatchableBeanContext context)
            || beanContext.getActiveBeanRegistrations(KafkaStreamsFactory.class).isEmpty()) {
            return;
        }
        // taken first: recreating one destroys the beans that received it, as the graph records them. The factory goes
        // first, so that the streams it started are closed before anything they run is destroyed
        List<Object> beans = new ArrayList<>();
        for (BeanRegistration<KafkaStreamsFactory> registration : beanContext.getActiveBeanRegistrations(KafkaStreamsFactory.class)) {
            add(beans, registration.bean());
        }
        // then the beans a topology was built from that the change built, such as the factory of a topology bean or a
        // bean it received: one that read what the replaced code gave as it was created, such as a topic name, would
        // give it to the topology built again. Recreating one destroys the topology beans that received it
        if (change != null) {
            addChangedSources(beans, change);
        }
        // then what the streams were built from, and the streams: a bean the graph did not destroy with the factory is
        // recreated on its own, so that no stream is built again on a builder that built its topology already
        for (Class<?> type : REBUILT_TYPES) {
            for (BeanRegistration<?> registration : beanContext.getActiveBeanRegistrations(type)) {
                add(beans, registration.bean());
            }
        }
        LOG.debug("Rebuilding the Kafka Streams: {}", reason);
        if (beanContext instanceof ConfigurableBeanContext configurable && configurable.findDependencyGraph().isPresent()) {
            leaveGroups();
        }
        // the streams load the classes their configuration names, such as a default serde, through the context
        // classloader: the thread that applies a reload has the runtime's, not the application's
        Thread thread = Thread.currentThread();
        ClassLoader previous = thread.getContextClassLoader();
        thread.setContextClassLoader(beanContext.getClassLoader());
        try {
            boolean recreated = false;
            for (Object bean : beans) {
                // false for a bean destroyed with one recreated before it, and for all of them in a context that does
                // not track bean dependencies: they are kept, and the streams keep running until a restart
                recreated |= context.recreate(bean);
            }
            if (recreated) {
                // the streams are context beans: nothing else asks for them again
                beanContext.getBeansOfType(KafkaStreams.class);
            }
        } catch (RuntimeException | LinkageError e) {
            LOG.error("The Kafka Streams could not be built again after the change ({}): the streams not built again stay closed until the application restarts. {}",
                reason, e.getMessage(), e);
        } finally {
            thread.setContextClassLoader(previous);
        }
    }

    /**
     * Closes the streams, leaving their consumer groups: the factory closes a stream without leaving, so the streams
     * built again with the same application id would wait for the group to time the old members out before they
     * get any partition. A stream closed here is closed already when the factory closes it.
     */
    private void leaveGroups() {
        // every stream the factories started, those the context does not hold among them
        for (BeanRegistration<KafkaStreamsFactory> registration : beanContext.getActiveBeanRegistrations(KafkaStreamsFactory.class)) {
            for (Map.Entry<KafkaStreams, ConfiguredStreamBuilder> stream : registration.bean().getStreams().entrySet()) {
                try {
                    stream.getKey().close(CloseOptions.groupMembershipOperation(CloseOptions.GroupMembershipOperation.LEAVE_GROUP).withTimeout(CLOSE_TIMEOUT));
                } catch (RuntimeException e) {
                    LOG.debug("The Kafka Streams {} could not leave their group: {}", stream.getValue().getName(), e.getMessage(), e);
                }
            }
        }
    }

    /**
     * Takes the singletons the context holds of the definitions a topology is built from that the change touches, but
     * for the factory, the builders, the topology beans and the streams, which the rebuild recreates in their order.
     *
     * @param beans The beans to recreate, added to
     * @param change The change
     */
    private void addChangedSources(List<Object> beans, ClassChangeEvent change) {
        for (BeanDefinition<?> definition : changedSources(change)) {
            for (BeanRegistration<?> registration : beanContext.getActiveBeanRegistrations(definition.getBeanType())) {
                Object bean = registration.bean();
                if (registration.getBeanDefinition().equals(definition) && !isRebuilt(bean)) {
                    add(beans, bean);
                }
            }
        }
    }

    private static boolean isRebuilt(Object bean) {
        if (bean instanceof KafkaStreamsFactory) {
            return true;
        }
        for (Class<?> type : REBUILT_TYPES) {
            if (type.isInstance(bean)) {
                return true;
            }
        }
        return false;
    }

    private static void add(List<Object> beans, Object bean) {
        for (Object taken : beans) {
            if (taken == bean) {
                return;
            }
        }
        beans.add(bean);
    }

    /**
     * Rebuilds the streams when a topology bean definition is registered or removed: the streams run the topology
     * built from the definitions there were. The first batch is what they were built from.
     */
    private final class TopologyDefinitionsWatcher implements BeanDefinitionWatcher<Object>, Ordered {
        @Override
        public void onChange(BeanDefinitionChange<Object> change) {
            if (!change.initial() && (!change.added().isEmpty() || !change.removed().isEmpty())) {
                rebuild("topology definitions changed", null);
            }
        }

        @Override
        public int getOrder() {
            return Ordered.LOWEST_PRECEDENCE;
        }
    }

    /**
     * Follows a class change applied in place, after the watches of other modules.
     */
    private final class ClassWatcher implements ClassChangeWatcher, Ordered {
        @Override
        public void onChange(ClassChangeEvent change) {
            if (change.strategy() == ReloadStrategy.RESTART) {
                // the new context builds its own streams, and the one it replaces closes these as it stops; they leave
                // their groups first, so that the new streams need not wait for the group to time them out
                leaveGroups();
                return;
            }
            if (!change.retiredLoaders().isEmpty()) {
                rebuild("a reload retired a classloader", change);
                return;
            }
            if (affectsTopology(change)) {
                rebuild("a class a topology is built from changed", change);
            }
        }

        @Override
        public int getOrder() {
            return Ordered.LOWEST_PRECEDENCE;
        }
    }
}
