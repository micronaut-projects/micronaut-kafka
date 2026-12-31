package io.micronaut.kafka.docs.consumer.errors

import io.micronaut.configuration.kafka.annotation.{ErrorStrategy, ErrorStrategyValue, KafkaListener}
import io.micronaut.context.annotation.Requires

@Requires(property = "spec.name", value = "ExceptionProductListenerTest")
// tag::annotation[]
@KafkaListener(
  value = "myGroup",
  errorStrategy = new ErrorStrategy(
    value = ErrorStrategyValue.RETRY_ON_ERROR,
    retryDelay = "50ms",
    retryCount = 3,
    exceptionTypes = Array(classOf[MyException], classOf[MySecondException])
  )
)
// end::annotation[]
class ExceptionProductListener

class MyException extends Exception

class MySecondException extends Exception
