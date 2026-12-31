package io.micronaut.kafka.docs.producer.fallback

// tag::imports[]
import io.micronaut.context.annotation.{Replaces, Requires}
import io.micronaut.core.util.StringUtils
import jakarta.inject.Singleton
// end::imports[]

@Requires(property = "spec.name", value = "MessageClientFallbackTest")
// tag::clazz[]
@Requires(property = "kafka.enabled", notEquals = StringUtils.TRUE, defaultValue = StringUtils.TRUE) // <1>
@Replaces(classOf[MessageClient]) // <2>
@Singleton
class MessageClientFallback extends MessageClient { // <3>

  override def send(message: String): Unit =
    throw UnsupportedOperationException() // <4>
}
// end::clazz[]
