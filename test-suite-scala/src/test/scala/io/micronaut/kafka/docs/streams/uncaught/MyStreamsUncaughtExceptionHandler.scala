package io.micronaut.kafka.docs.streams.uncaught

// tag::imports[]
import io.micronaut.configuration.kafka.streams.event.BeforeKafkaStreamStart
import io.micronaut.context.annotation.Requires
import io.micronaut.context.event.ApplicationEventListener
import jakarta.inject.Singleton
import org.apache.kafka.streams.errors.StreamsUncaughtExceptionHandler
import org.apache.kafka.streams.errors.StreamsUncaughtExceptionHandler.StreamThreadExceptionResponse
// end::imports[]

@Requires(property = "spec.name", value = "MyStreamsUncaughtExceptionHandlerTest")
// tag::clazz[]
@Singleton
class MyStreamsUncaughtExceptionHandler
  extends ApplicationEventListener[BeforeKafkaStreamStart], StreamsUncaughtExceptionHandler {

  @volatile var dangerAvoided = false

  override def onApplicationEvent(event: BeforeKafkaStreamStart): Unit =
    event.getKafkaStreams.setUncaughtExceptionHandler(this)

  override def handle(exception: Throwable): StreamThreadExceptionResponse =
    exception.getCause match
      case _: MyException =>
        dangerAvoided = true
        StreamThreadExceptionResponse.REPLACE_THREAD
      case _ => StreamThreadExceptionResponse.SHUTDOWN_APPLICATION
}
// end::clazz[]

class MyException(message: String) extends RuntimeException(message)
