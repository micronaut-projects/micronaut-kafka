package io.micronaut.kafka.docs.admin

// tag::imports[]
import io.micronaut.context.annotation.{Bean, Factory, Requires}
import org.apache.kafka.clients.admin.{AdminClient, CreateTopicsOptions, NewTopic}
// end::imports[]

@Requires(property = "spec.name", value = "MyTopicFactoryTest")
// tag::clazz[]
@Requires(bean = classOf[AdminClient])
@Factory
class MyTopicFactory {

  @Bean
  def options(): CreateTopicsOptions =
    CreateTopicsOptions().timeoutMs(5000).validateOnly(true).retryOnQuotaViolation(false)

  @Bean
  def topic1(): NewTopic = NewTopic("my-new-topic-1", 1, 1.toShort)

  @Bean
  def topic2(): NewTopic = NewTopic("my-new-topic-2", 2, 1.toShort)
}
// end::clazz[]
