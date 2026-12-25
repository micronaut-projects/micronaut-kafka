package io.micronaut.kafka.docs.consumer.errors

import io.micronaut.configuration.kafka.annotation.{ErrorStrategy, ErrorStrategyValue, KafkaListener}
import io.micronaut.configuration.kafka.exceptions.KafkaListenerException
import io.micronaut.configuration.kafka.retry.ConditionalRetryBehaviourHandler
import io.micronaut.configuration.kafka.retry.ConditionalRetryBehaviourHandler.ConditionalRetryBehaviour
import io.micronaut.context.annotation.Requires

@Requires(property = "spec.name", value = "RetryProductListenerTest")
// tag::annotation[]
@KafkaListener(
  value = "myGroup",
  errorStrategy = new ErrorStrategy(
    value = ErrorStrategyValue.RETRY_CONDITIONALLY_ON_ERROR
  )
)
class ConditionalRetryListener extends ConditionalRetryBehaviourHandler {

  override def conditionalRetryBehaviour(exception: KafkaListenerException): ConditionalRetryBehaviour =
    if shouldRetry(exception) then ConditionalRetryBehaviour.RETRY else ConditionalRetryBehaviour.SKIP

  // ...
// end::annotation[]

  private def shouldRetry(exception: KafkaListenerException): Boolean = true
}
