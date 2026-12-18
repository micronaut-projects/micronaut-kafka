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

import io.micronaut.configuration.kafka.ProducerRegistry;
import io.micronaut.configuration.kafka.TransactionalProducerRegistry;
import io.micronaut.configuration.kafka.admin.AdminClientFactory;
import io.micronaut.configuration.kafka.config.AbstractKafkaConfiguration;
import io.micronaut.configuration.kafka.annotation.KafkaClient;
import io.micronaut.configuration.kafka.annotation.KafkaListener;
import io.micronaut.configuration.kafka.annotation.Topic;
import io.micronaut.configuration.kafka.event.KafkaConsumerRegistrarReloadedEvent;
import io.micronaut.configuration.kafka.serde.CompositeSerdeRegistry;
import io.micronaut.configuration.kafka.serde.SerdeRegistry;
import io.micronaut.context.ApplicationContext;
import io.micronaut.context.BeanContext;
import io.micronaut.context.BeanRegistration;
import io.micronaut.context.DefaultBeanContext;
import io.micronaut.context.Qualifier;
import io.micronaut.context.WatchableBeanContext;
import io.micronaut.context.annotation.Context;
import io.micronaut.context.env.DevelopmentActive;
import io.micronaut.context.event.ApplicationEventListener;
import io.micronaut.context.event.BeanCreatedEvent;
import io.micronaut.context.event.BeanCreatedEventListener;
import io.micronaut.context.event.BeanPreDestroyEvent;
import io.micronaut.context.event.BeanPreDestroyEventListener;
import io.micronaut.context.reload.BeanRetentionPolicy;
import io.micronaut.context.reload.ClassChange;
import io.micronaut.context.reload.ClassChangeEvent;
import io.micronaut.context.reload.ReloadStrategy;
import io.micronaut.context.watch.BeanDefinitionChange;
import io.micronaut.context.watch.BeanDefinitionWatcher;
import io.micronaut.context.watch.ClassChangeWatcher;
import io.micronaut.core.annotation.AnnotationMetadata;
import io.micronaut.core.annotation.Internal;
import io.micronaut.core.order.OrderUtil;
import io.micronaut.core.order.Ordered;
import io.micronaut.inject.BeanDefinition;
import io.micronaut.inject.BeanType;
import io.micronaut.inject.ExecutableMethod;
import io.micronaut.inject.qualifiers.Qualifiers;
import io.micronaut.scheduling.TaskExecutors;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serializer;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.lang.annotation.Annotation;
import java.lang.reflect.Array;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.regex.Pattern;
import java.util.stream.Stream;

/**
 * Keeps the Kafka consumers, producers and serdes in step with the code in development mode. It exists only in
 * development mode, so nothing of it is on the path of a record consumed or produced.
 *
 * <ul>
 *     <li>A {@link KafkaListener} bean definition registered or removed, the listener on the class or on a method, or a listener class changed in place,
 *     restarts the consumers: the {@link KafkaConsumerProcessor} stops every consumer it started, waiting for the
 *     records they are handling, then the changed listener beans are recreated, then the processor, which starts the
 *     consumers again on the new listener beans.</li>
 *     <li>A serializer, deserializer, serde or serde registry bean definition registered or removed recreates the
 *     serde registries and the producer registries, as a class change of one does.</li>
 *     <li>A class change applied in place that retires a classloader, or that changes a serializer, a deserializer,
 *     a serde, a serde registry, a factory that produces one of these, or a {@link KafkaClient}, recreates the serde registries and the producer registries,
 *     whose maps are keyed by the classes of the generation that filled them. A serializer, deserializer or serde bean
 *     the change built, such as the product of a changed factory method, is recreated first, so that a registry that
 *     received it is created again with the new one. The beans that received them, the
 *     {@link KafkaClient} advice with its producers and the consumer processor among them, are destroyed with them,
 *     as the dependency graph records.</li>
 *     <li>A class change applied in place that touches none of these recreates nothing.</li>
 * </ul>
 *
 * <p>The context creates a recreated processor, or one destroyed as a dependent of a recreated bean, again at once,
 * and gives it the listener methods it gave it at startup, so that it starts the consumers again on top of the new
 * beans. That covers a bean the processor received that another module recreates, such as a JSON mapper.</p>
 *
 * <p>The beans are recreated with the classloader of the context as the context classloader of the thread, through
 * which the Kafka clients load the classes their configuration names. A recreation that fails, such as a consumer that
 * cannot be built, is logged as an error: the consumers not started again stay stopped until the application
 * restarts.</p>
 *
 * <p>A change that restarts the application is ignored: the new context starts new consumers, and the one it
 * replaces closes its own as it stops. The processor has no way to stop the consumers of one bean, so a change of
 * one listener restarts all of them. Each bean is recreated through {@link WatchableBeanContext#recreate(Object)};
 * a context that does not track bean dependencies recreates nothing, and the consumers keep running as they are
 * until a restart.</p>
 *
 * <p>The configuration is not watched: every Kafka configuration bean requires the {@code KafkaDefaultConfiguration}
 * bean, which binds all of {@code kafka}, so the development runtime restarts the application for any change under
 * it, and the new context builds its clients from the new values.</p>
 *
 * <p>In development mode {@link AdminClientFactory} builds the admin client from a
 * {@link io.micronaut.configuration.kafka.config.RetainedKafkaConfiguration}, which receives nothing of the context,
 * and retains it across a restart with {@link io.micronaut.context.annotation.Retain}, until a change under
 * {@code kafka} releases it, unless a bean replaces the Kafka configuration or a listener may change it: the admin client
 * is then built from that configuration and not retained. This reloader refuses it while the configuration names a class of
 * the application, such as a metric reporter or a SASL callback handler, which the admin client would instantiate and
 * keep running from the retired generation. Neither the consumers, the producers nor the streams are retained: they
 * run the application's listeners and serdes.</p>
 *
 * <p>The watches run after those of other modules, so that a serde or a mapper another module recreates for the
 * same change is in place before this reloader restarts the consumers. It holds the context only, never a Kafka bean: a bean that received one is a dependent of it, which recreating it
 * would destroy along with its watches.</p>
 *
 * @author graemerocher
 * @since 6.4.0
 */
@Internal
@Context
@DevelopmentActive
final class DevelopmentKafkaReloader implements BeanRetentionPolicy,
    BeanPreDestroyEventListener<KafkaConsumerProcessor>, BeanCreatedEventListener<KafkaConsumerProcessor> {

    private static final Logger LOG = LoggerFactory.getLogger(DevelopmentKafkaReloader.class);

    /**
     * The types whose beans cache by class: the serde registries, and the producer registries with the producers
     * they built for a key and value type.
     */
    private static final List<Class<?>> TYPE_CACHES = List.of(SerdeRegistry.class, ProducerRegistry.class, TransactionalProducerRegistry.class);

    /**
     * The types of a class whose change makes the serdes and producers built from it stale.
     */
    private static final List<Class<?>> SERDE_TYPES = List.of(Serializer.class, Deserializer.class, Serde.class, SerdeRegistry.class);

    /**
     * The serde beans a registry may have received: those a change applied in place recreates before the registries.
     */
    private static final List<Class<?>> SERDE_PRODUCT_TYPES = List.of(Serializer.class, Deserializer.class, Serde.class);

    /**
     * The listener beans: a {@link KafkaListener} or {@link Topic} on the class, or on an executable method.
     */
    private static final Qualifier<Object> LISTENERS = new ListenerQualifier();

    /**
     * The serde beans: a serializer, a deserializer, a serde or a serde registry.
     */
    private static final Qualifier<Object> SERDES = new SerdeQualifier();

    /**
     * The properties under {@code kafka} that are not those of the admin client, as {@code KafkaDefaultConfiguration}
     * leaves them out.
     */
    private static final List<String> NOT_ADMIN_PROPERTIES = List.of("embedded", "consumers", "producers", "streams");

    /**
     * A fully qualified class name: a value of the configuration that Kafka may load as a class. Possessive, so that a
     * long value does not overflow the stack.
     */
    private static final Pattern CLASS_NAME = Pattern.compile("(?:[\\p{L}_$][\\p{L}\\p{N}_$]*+\\.)++[\\p{L}_$][\\p{L}\\p{N}_$]*+");

    /**
     * How long a restart waits for the consumers to stop, as each finishes the records it is handling, before it
     * leaves the recreation to the moment they have all stopped.
     */
    Duration consumersStopTimeout = Duration.ofSeconds(30);

    private final BeanContext beanContext;
    // Only IDs survive a reload. Consumers and callbacks may reference the previous classloader.
    private final Set<String> pendingRuntimeIds = new LinkedHashSet<>();
    // Guarded by pendingRuntimeIds. Deliver events in order without blocking bean recreation on an owner.
    private @Nullable KafkaConsumerProcessor currentRegistrar;
    private long registrarGeneration;
    private CompletableFuture<Void> registrarNotifications = CompletableFuture.completedFuture(null);

    /**
     * The restart that waits for the consumers to stop, guarded by this reloader.
     */
    private PendingRestart pending;

    /**
     * @param beanContext The context, watched when it can be
     */
    DevelopmentKafkaReloader(BeanContext beanContext) {
        this.beanContext = beanContext;
        if (beanContext instanceof WatchableBeanContext watchable) {
            watchable.definitions().qualifier(LISTENERS).watch(new ListenerDefinitionsWatcher());
            // one watch for every serde type, so that a definition of several of them restarts the consumers once
            watchable.definitions().qualifier(SERDES).watch(new SerdeDefinitionsWatcher());
            watchable.classChanges().watch(new ClassWatcher());
        }
    }

    @Override
    public KafkaConsumerProcessor onPreDestroy(BeanPreDestroyEvent<KafkaConsumerProcessor> event) {
        KafkaConsumerProcessor processor = event.getBean();
        synchronized (pendingRuntimeIds) {
            if (currentRegistrar == processor) {
                if (isReloadContextRunning()) {
                    captureRuntimeIds(processor);
                }
                currentRegistrar = null;
            }
        }
        return processor;
    }

    private void captureRuntimeIds(KafkaConsumerProcessor processor) {
        registrarGeneration++;
        pendingRuntimeIds.addAll(processor.stopAcceptingRegistrationsForReload());
        if (!pendingRuntimeIds.isEmpty()) {
            // A replacement can already exist while the old processor still occupies all workers.
            registrarNotifications = CompletableFuture.allOf(registrarNotifications, processor.pollLoopsStopped());
        }
    }

    @Override
    public KafkaConsumerProcessor onCreated(BeanCreatedEvent<KafkaConsumerProcessor> event) {
        long generation;
        synchronized (pendingRuntimeIds) {
            // The context evicts a singleton before pre-destroy callbacks. A lookup can create
            // its successor first, in which case this callback owns the handoff instead.
            if (currentRegistrar != null && currentRegistrar != event.getBean()) {
                captureRuntimeIds(currentRegistrar);
            }
            currentRegistrar = event.getBean();
            if (pendingRuntimeIds.isEmpty()) {
                return event.getBean();
            }
            generation = registrarGeneration;
            event.getBean().reserveIdsForReload(pendingRuntimeIds);
        }
        if (isReloadContextRunning()) {
            // Resolve the replacement on another thread, after the context publishes the new singleton.
            ExecutorService executor = beanContext.getBean(ExecutorService.class, Qualifiers.byName(TaskExecutors.SCHEDULED));
            synchronized (pendingRuntimeIds) {
                registrarNotifications = registrarNotifications
                    .thenRunAsync(() -> publishRegistrarReload(generation), executor)
                    .exceptionally(failure -> {
                        LOG.error("Could not notify runtime Kafka consumer owners after a reload", failure);
                        return null;
                    });
            }
        }
        return event.getBean();
    }

    private void publishRegistrarReload(long generation) {
        if (!isReloadContextRunning()) {
            return;
        }
        Thread thread = Thread.currentThread();
        ClassLoader previous = thread.getContextClassLoader();
        thread.setContextClassLoader(beanContext.getClassLoader());
        try {
            KafkaConsumerProcessor replacement = beanContext.getBean(KafkaConsumerProcessor.class);
            Set<String> ids;
            synchronized (pendingRuntimeIds) {
                if (generation != registrarGeneration) {
                    return;
                }
                ids = Set.copyOf(pendingRuntimeIds);
            }
            try {
                notifyRegistrarOwners(new KafkaConsumerRegistrarReloadedEvent(replacement, ids));
            } finally {
                replacement.reserveIdsForReload(Set.of());
                synchronized (pendingRuntimeIds) {
                    // A replacement during delivery needs the same IDs, even if no owner registered in time.
                    if (generation == registrarGeneration) {
                        pendingRuntimeIds.clear();
                    }
                }
            }
        } finally {
            thread.setContextClassLoader(previous);
        }
    }

    private void notifyRegistrarOwners(KafkaConsumerRegistrarReloadedEvent event) {
        // Use the application event publisher's selection and order, isolating each owner's failure.
        beanContext.getBeansOfType(ApplicationEventListener.class, Qualifiers.byTypeArguments(KafkaConsumerRegistrarReloadedEvent.class))
            .stream()
            .sorted(OrderUtil.COMPARATOR_ZERO)
            .forEach(listener -> {
                try {
                    if (listener.supports(event)) {
                        listener.onApplicationEvent(event);
                    }
                } catch (Exception | LinkageError e) {
                    LOG.error("Could not restore runtime Kafka consumers for listener {}", listener.getClass().getName(), e);
                }
            });
    }

    private boolean isReloadContextRunning() {
        return beanContext instanceof DefaultBeanContext context && context.isRunning() && !context.isStoppingOrStopped();
    }

    /**
     * Refuses the admin client of {@link AdminClientFactory}, which it retains, when the configuration names a class of
     * the application.
     *
     * @param registration The bean's registration
     * @return {@link Decision#REFUSE} for the admin client while the configuration names a class of the application
     */
    @Override
    public Decision decide(BeanRegistration<?> registration) {
        return isAdminClient(registration) && namesApplicationClass() ? Decision.REFUSE : Decision.ABSTAIN;
    }

    private static boolean isAdminClient(BeanRegistration<?> registration) {
        BeanDefinition<?> definition = registration.getBeanDefinition();
        return definition.getBeanType() == AdminClient.class
            && definition.getDeclaringType().filter(type -> type == AdminClientFactory.class).isPresent();
    }

    /**
     * Whether a property of the admin client's configuration names a class the application defines, rather than the
     * classpath Kafka is loaded from: the admin client would instantiate it and keep it running, and the retired
     * generation reachable, after the restart replaced it.
     */
    private boolean namesApplicationClass() {
        if (!(beanContext instanceof ApplicationContext applicationContext)) {
            return false;
        }
        Map<String, Object> properties = applicationContext.getEnvironment().getProperties(AbstractKafkaConfiguration.PREFIX);
        for (Map.Entry<String, Object> property : properties.entrySet()) {
            String key = property.getKey();
            if (NOT_ADMIN_PROPERTIES.stream().noneMatch(key::startsWith) && namesApplicationClass(property.getValue())) {
                if (LOG.isDebugEnabled()) {
                    LOG.debug("The Kafka admin client is not retained across the restart: {}.{} names a class of the application",
                        AbstractKafkaConfiguration.PREFIX, key);
                }
                return true;
            }
        }
        return false;
    }

    private boolean namesApplicationClass(Object value) {
        if (value == null) {
            return false;
        }
        if (value instanceof Class<?> type) {
            return isApplicationClass(type);
        }
        if (value instanceof Collection<?> values) {
            return values.stream().anyMatch(this::namesApplicationClass);
        }
        if (value.getClass().isArray()) {
            for (int i = 0; i < Array.getLength(value); i++) {
                if (namesApplicationClass(Array.get(value, i))) {
                    return true;
                }
            }
            return false;
        }
        // a list of class names, or a JAAS configuration that names a login module
        for (String token : value.toString().split("[\\s,;=\"']+")) {
            if (CLASS_NAME.matcher(token).matches() && isApplicationClass(load(token, beanContext.getClassLoader()))) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether a class was loaded by neither the classloader of the Kafka clients nor one of its parents.
     */
    private static boolean isApplicationClass(Class<?> type) {
        if (type == null) {
            return false;
        }
        ClassLoader loader = type.getClassLoader();
        if (loader == null) {
            return false;
        }
        for (ClassLoader kafka = AdminClient.class.getClassLoader(); kafka != null; kafka = kafka.getParent()) {
            if (kafka == loader) {
                return false;
            }
        }
        return true;
    }

    private void onClassChange(ClassChangeEvent change) {
        if (change.strategy() == ReloadStrategy.RESTART) {
            // the new context starts its own consumers, and the one it replaces closes these as it stops
            return;
        }
        if (!change.retiredLoaders().isEmpty()) {
            restartConsumers(true, List.of(), "a reload retired a classloader");
            return;
        }
        List<String> listeners = new ArrayList<>();
        boolean classesTouchTypeCaches = collectChangedClasses(change, listeners);
        boolean definitionsTouchTypeCaches = collectChangedDefinitions(change, listeners);
        boolean typeCaches = classesTouchTypeCaches || definitionsTouchTypeCaches;
        // a change that touches none of these needs nothing: a module that recreated a bean the processor received,
        // such as a JSON mapper, destroyed the processor with it, and the context created it again and restarted it
        if (typeCaches || !listeners.isEmpty()) {
            List<Object> serdes = typeCaches ? changedSerdeBeans(change) : List.of();
            restartConsumers(typeCaches, listeners, serdes, typeCaches ? "a serde or a Kafka client changed" : listeners + " changed");
        }
    }

    /**
     * The serializers, deserializers and serdes the context holds that the change built: a serde a factory method
     * produced was built by the code the change replaced, and the registries recreated after it would receive it as it
     * was.
     *
     * @param change The change
     * @return The beans, recreated before the registries
     */
    private List<Object> changedSerdeBeans(ClassChangeEvent change) {
        List<Object> beans = new ArrayList<>();
        for (Class<?> type : SERDE_PRODUCT_TYPES) {
            for (BeanRegistration<?> registration : beanContext.getActiveBeanRegistrations(type)) {
                if (change.affectsDefinition(registration.getBeanDefinition())) {
                    add(beans, registration.bean());
                }
            }
        }
        return beans;
    }

    /**
     * Adds the changed classes that are listeners, as the new classloader defines them.
     *
     * @param change The change
     * @param listeners The listener classes, added to
     * @return Whether a changed class is a serde or a Kafka client
     */
    private static boolean collectChangedClasses(ClassChangeEvent change, List<String> listeners) {
        boolean typeCaches = false;
        for (ClassChange classChange : change.changes()) {
            String className = classChange.className();
            Class<?> type = load(className, change.newLoader());
            if (isListener(type)) {
                listeners.add(className);
            }
            if (isSerdeOrClient(type)) {
                typeCaches = true;
            }
        }
        return typeCaches;
    }

    /**
     * Adds the listeners among the definitions the change touches, as the beans were when the context was compiled: a
     * change applied in place leaves the definitions as they were.
     *
     * @param change The change
     * @param listeners The listener classes, added to
     * @return Whether a definition the change touches is a serde or a Kafka client
     */
    private boolean collectChangedDefinitions(ClassChangeEvent change, List<String> listeners) {
        boolean typeCaches = false;
        for (BeanDefinition<?> definition : changedDefinitions(change)) {
            String beanType = definition.getBeanType().getName();
            if (declares(definition, KafkaListener.class) && !listeners.contains(beanType)) {
                listeners.add(beanType);
            }
            if (isSerdeType(definition.getBeanType()) || declares(definition, KafkaClient.class)) {
                typeCaches = true;
            }
        }
        return typeCaches;
    }

    private static Class<?> load(String className, ClassLoader loader) {
        try {
            return Class.forName(className, false, loader);
        } catch (ClassNotFoundException | LinkageError e) {
            // removed, or not loadable on its own: nothing of the new generation is built from it
            return null;
        }
    }

    private static boolean isListener(Class<?> type) {
        return type != null && hasAnnotation(type.getAnnotations(), KafkaListener.class);
    }

    private static boolean isSerdeOrClient(Class<?> type) {
        if (type == null) {
            return false;
        }
        for (Class<?> serdeType : SERDE_TYPES) {
            if (serdeType.isAssignableFrom(type)) {
                return true;
            }
        }
        return hasAnnotation(type.getAnnotations(), KafkaClient.class);
    }

    /**
     * Whether an annotation is present, or is the stereotype of one that is.
     */
    private static boolean hasAnnotation(Annotation[] annotations, Class<? extends Annotation> wanted) {
        for (Annotation annotation : annotations) {
            Class<? extends Annotation> annotationType = annotation.annotationType();
            if (annotationType == wanted || annotationType.isAnnotationPresent(wanted)) {
                return true;
            }
        }
        return false;
    }

    /**
     * The definitions of the context built from a class of a change applied in place: its bean type or a superclass
     * of it, the factory that declares it, or the class its advice intercepts, as the event tells.
     *
     * @param change The change
     * @return The definitions
     */
    private List<BeanDefinition<?>> changedDefinitions(ClassChangeEvent change) {
        List<BeanDefinition<?>> changed = new ArrayList<>();
        for (BeanDefinition<?> definition : beanContext.getAllBeanDefinitions()) {
            if (change.affectsDefinition(definition)) {
                changed.add(definition);
            }
        }
        return changed;
    }

    /**
     * Whether a definition carries a stereotype, on the class or an executable method.
     *
     * @param definition The definition
     * @param stereotype The stereotype
     * @return Whether it is there
     */
    private static boolean declares(BeanDefinition<?> definition, Class<? extends Annotation> stereotype) {
        try {
            if (definition.getAnnotationMetadata().hasStereotype(stereotype)) {
                return true;
            }
            for (ExecutableMethod<?, ?> method : definition.getExecutableMethods()) {
                if (method.getAnnotationMetadata().hasStereotype(stereotype)) {
                    return true;
                }
            }
            return false;
        } catch (RuntimeException | LinkageError e) {
            // a method that no longer resolves: what it was is unknown, so it counts
            return true;
        }
    }

    private static boolean isSerdeType(Class<?> beanType) {
        for (Class<?> serdeType : SERDE_TYPES) {
            if (serdeType.isAssignableFrom(beanType)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Stops the consumers, then recreates what changed and the consumer processor. The context creates the processor
     * again at once and gives it the listener methods, as at startup, so that it starts the consumers again on top of
     * the new beans. Nothing is created that was not created already, but for the listener beans the processor
     * starts.
     *
     * @param typeCaches Whether to recreate the serde and producer registries, and the beans that received them
     * @param listeners The listener classes that changed, whose beans are recreated
     * @param reason Why, for the log
     */
    private void restartConsumers(boolean typeCaches, List<String> listeners, String reason) {
        restartConsumers(typeCaches, listeners, List.of(), reason);
    }

    /**
     * Recreates what changed and the consumer processor, as {@link #restartConsumers(boolean, List, String)} does,
     * and the serdes the change built before the registries.
     *
     * @param typeCaches Whether to recreate the serde and producer registries, and the beans that received them
     * @param listeners The listener classes that changed, whose beans are recreated
     * @param serdes The serializers, deserializers and serdes the change built, recreated before the registries
     * @param reason Why, for the log
     */
    private synchronized void restartConsumers(boolean typeCaches, List<String> listeners, List<Object> serdes, String reason) {
        if (!(beanContext instanceof WatchableBeanContext context)) {
            return;
        }
        // taken first: recreating one destroys the beans that received it, as the graph records them. The listener
        // beans go first, as the processor starts its consumers again as soon as it is recreated, on the listener
        // beans it finds then; it goes last, recreated already, and so skipped, when a registry it received was. The
        // serdes go before the registries, so that a registry that received one is created again with the new one
        List<Object> beans = new ArrayList<>();
        if (!listeners.isEmpty()) {
            addListenerBeans(beans, listeners);
        }
        for (Object serde : serdes) {
            add(beans, serde);
        }
        if (typeCaches) {
            addTypeCacheBeans(beans);
        }
        for (BeanRegistration<KafkaConsumerProcessor> registration : beanContext.getActiveBeanRegistrations(KafkaConsumerProcessor.class)) {
            add(beans, registration.bean());
        }
        if (beans.isEmpty()) {
            return;
        }
        LOG.debug("Restarting the Kafka consumers: {}", reason);
        // the Kafka clients load the classes their configuration names, such as a metric reporter, through the context
        // classloader: the thread that applies a reload has the runtime's, not the application's
        Thread thread = Thread.currentThread();
        ClassLoader previous = thread.getContextClassLoader();
        thread.setContextClassLoader(beanContext.getClassLoader());
        try {
            if (context.isRecreateSupported() && !consumersStopped(typeCaches, listeners, serdes, reason)) {
                return;
            }
            for (Object bean : beans) {
                // false for a bean destroyed with one recreated before it, and for all of them in a context that does
                // not track bean dependencies: they are kept, and the consumers keep running until a restart
                context.recreate(bean);
            }
        } catch (RuntimeException | LinkageError e) {
            LOG.error("The Kafka consumers could not be restarted after the change ({}): the consumers not started again stay stopped until the application restarts. {}",
                reason, e.getMessage(), e);
        } finally {
            thread.setContextClassLoader(previous);
        }
    }

    /**
     * Stops the consumers, waiting for the records they are handling, so that no listener bean is destroyed, and its
     * pre-destroy methods run, while a consumer still delivers records to it: the processor, recreated after the
     * listener beans, starts the new consumers on the new listener beans. A listener still handling a record when the
     * wait ends is not destroyed under it: the restart is done again once every consumer has stopped.
     *
     * @return Whether the consumers have stopped, and the restart may go on
     */
    private boolean consumersStopped(boolean typeCaches, List<String> listeners, List<Object> serdes, String reason) {
        if (pending != null) {
            // a restart already waits for the same consumers: this change is made with it, in one restart
            pending.add(typeCaches, listeners, serdes, reason);
            return false;
        }
        List<CompletableFuture<Void>> stopping = new ArrayList<>();
        for (BeanRegistration<KafkaConsumerProcessor> registration : beanContext.getActiveBeanRegistrations(KafkaConsumerProcessor.class)) {
            stopping.add(registration.bean().shutdownGracefully());
        }
        CompletableFuture<Void> stopped = CompletableFuture.allOf(stopping.toArray(CompletableFuture[]::new));
        try {
            stopped.get(consumersStopTimeout.toMillis(), TimeUnit.MILLISECONDS);
            return true;
        } catch (TimeoutException e) {
            LOG.warn("A Kafka listener is still handling a record after {}: the consumers are restarted on the changed listeners once it is handled ({})",
                consumersStopTimeout, reason);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (ExecutionException e) {
            // a consumer whose thread ended with an error is not handling a record any more
            return true;
        }
        PendingRestart restart = new PendingRestart();
        restart.add(typeCaches, listeners, serdes, reason);
        pending = restart;
        stopped.whenCompleteAsync((ignored, error) -> {
            synchronized (this) {
                pending = null;
                // unless the application stopped meanwhile
                if (beanContext.isRunning()) {
                    restartConsumers(restart.typeCaches, List.copyOf(restart.listeners), restart.serdes, String.join(", ", restart.reasons));
                }
            }
        });
        return false;
    }

    /**
     * Takes the listener beans of the changed listener classes.
     *
     * @param beans The beans to recreate, added to
     * @param listeners The listener classes that changed
     */
    private void addListenerBeans(List<Object> beans, List<String> listeners) {
        Set<String> names = new HashSet<>(listeners);
        for (BeanRegistration<?> registration : beanContext.getActiveBeanRegistrations(LISTENERS)) {
            if (names.contains(registration.getBeanDefinition().getBeanType().getName())) {
                add(beans, registration.bean());
            }
        }
    }

    /**
     * Takes the serde registries but the composite, then the other type caches.
     *
     * @param beans The beans to recreate, added to
     */
    private void addTypeCacheBeans(List<Object> beans) {
        // the composite received the other serde registries: the first of them destroys it and the processor, and
        // recreating it before them would restart the consumers once more. Each further custom registry still
        // does, as the context recreates one bean at a time and has no way to recreate them as a batch
        for (BeanRegistration<SerdeRegistry> registration : beanContext.getActiveBeanRegistrations(SerdeRegistry.class)) {
            if (!(registration.bean() instanceof CompositeSerdeRegistry)) {
                add(beans, registration.bean());
            }
        }
        for (Class<?> type : TYPE_CACHES) {
            for (BeanRegistration<?> registration : beanContext.getActiveBeanRegistrations(type)) {
                add(beans, registration.bean());
            }
        }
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
     * Selects the listener beans, whether {@link KafkaListener} or {@link Topic} is on the class or only on a method.
     * The class metadata of a bean is read first, which needs nothing loaded. The methods are read only for a bean that
     * requires method processing, as a bean whose methods the {@link KafkaConsumerProcessor} receives does; that skips
     * the executable methods of every other bean, and the class that holds them. A reference, which has no methods to
     * read, is kept when it requires method processing.
     */
    private static final class ListenerQualifier implements Qualifier<Object> {
        @Override
        public <B extends BeanType<Object>> Stream<B> reduce(Class<Object> beanType, Stream<B> candidates) {
            return candidates.filter(ListenerQualifier::isListenerBean);
        }

        @Override
        public boolean doesQualify(Class<Object> beanType, BeanType<Object> candidate) {
            return isListenerBean(candidate);
        }

        private static boolean isListenerBean(BeanType<?> candidate) {
            AnnotationMetadata metadata = candidate.getAnnotationMetadata();
            if (metadata.hasStereotype(KafkaListener.class) || metadata.hasStereotype(Topic.class)) {
                return true;
            }
            if (!candidate.requiresMethodProcessing()) {
                return false;
            }
            if (!(candidate instanceof BeanDefinition<?> definition)) {
                return true;
            }
            for (ExecutableMethod<?, ?> method : definition.getExecutableMethods()) {
                AnnotationMetadata methodMetadata = method.getAnnotationMetadata();
                if (methodMetadata.hasStereotype(KafkaListener.class) || methodMetadata.hasStereotype(Topic.class)) {
                    return true;
                }
            }
            return false;
        }

        @Override
        public String toString() {
            return "Kafka listeners";
        }
    }

    /**
     * Selects the beans of any of the {@link #SERDE_TYPES}, by the bean type.
     */
    private static final class SerdeQualifier implements Qualifier<Object> {
        @Override
        public <B extends BeanType<Object>> Stream<B> reduce(Class<Object> beanType, Stream<B> candidates) {
            return candidates.filter(SerdeQualifier::isSerdeBean);
        }

        @Override
        public boolean doesQualify(Class<Object> beanType, BeanType<Object> candidate) {
            return isSerdeBean(candidate);
        }

        private static boolean isSerdeBean(BeanType<?> candidate) {
            return isSerdeType(candidate.getBeanType());
        }

        @Override
        public String toString() {
            return "Kafka serdes";
        }
    }

    /**
     * Restarts the consumers when a listener definition is registered or removed, the listener being on the class or
     * on a method. The first batch is what the
     * processor was given at startup.
     */
    private final class ListenerDefinitionsWatcher implements BeanDefinitionWatcher<Object>, Ordered {
        @Override
        public void onChange(BeanDefinitionChange<Object> change) {
            if (change.initial() || (change.added().isEmpty() && change.removed().isEmpty())) {
                return;
            }
            List<String> changed = new ArrayList<>();
            for (BeanDefinition<Object> definition : change.removed()) {
                changed.add(definition.getBeanType().getName());
            }
            for (BeanDefinition<Object> definition : change.added()) {
                changed.add(definition.getBeanType().getName());
            }
            restartConsumers(false, changed, "listener definitions changed");
        }

        @Override
        public int getOrder() {
            return Ordered.LOWEST_PRECEDENCE;
        }
    }

    /**
     * Recreates the serde and producer registries when a serde, serializer, deserializer or serde registry definition
     * is registered or removed, as the in-place class change only sees the definitions that remain. The first batch
     * is what the registries were built from.
     */
    private final class SerdeDefinitionsWatcher implements BeanDefinitionWatcher<Object>, Ordered {
        @Override
        public void onChange(BeanDefinitionChange<Object> change) {
            if (!change.initial() && (!change.added().isEmpty() || !change.removed().isEmpty())) {
                restartConsumers(true, List.of(), "serde definitions changed");
            }
        }

        @Override
        public int getOrder() {
            return Ordered.LOWEST_PRECEDENCE;
        }
    }

    /**
     * Follows a class change applied in place.
     */
    private final class ClassWatcher implements ClassChangeWatcher, Ordered {
        @Override
        public void onChange(ClassChangeEvent change) {
            onClassChange(change);
        }

        @Override
        public int getOrder() {
            return Ordered.LOWEST_PRECEDENCE;
        }
    }

    /**
     * The changes a restart waits to make for the consumers to stop, made together once they have.
     */
    private static final class PendingRestart {
        private boolean typeCaches;
        private final Set<String> listeners = new LinkedHashSet<>();
        private final List<Object> serdes = new ArrayList<>();
        private final Set<String> reasons = new LinkedHashSet<>();

        void add(boolean typeCaches, List<String> listeners, List<Object> serdes, String reason) {
            this.typeCaches |= typeCaches;
            this.listeners.addAll(listeners);
            for (Object serde : serdes) {
                DevelopmentKafkaReloader.add(this.serdes, serde);
            }
            reasons.add(reason);
        }
    }
}
