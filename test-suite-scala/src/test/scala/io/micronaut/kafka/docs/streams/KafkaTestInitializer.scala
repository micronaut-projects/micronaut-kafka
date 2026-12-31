package io.micronaut.kafka.docs.streams

import io.micronaut.context.annotation.{BootstrapContextCompatible, Requires, Value}
import io.micronaut.context.env.{BootstrapPropertySourceLocator, Environment, PropertySource}
import jakarta.annotation.PostConstruct
import jakarta.inject.Singleton
import org.apache.kafka.clients.admin.{AdminClient, AdminClientConfig, NewTopic}

import scala.jdk.CollectionConverters.*
import scala.util.Using

@Requires(property = "spec.name", value = "WordCountStreamTest")
@BootstrapContextCompatible
@Singleton
class KafkaTestInitializer(@Value("${kafka.bootstrap.servers}") bootstrapServers: String)
  extends BootstrapPropertySourceLocator:

  @PostConstruct
  def initializeTopics(): Unit =
    val topics = Set("streams-plaintext-input", "named-word-count-input", "my-other-stream", "no-op-input")
    val properties = Map[String, AnyRef](AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG -> bootstrapServers)
    Using.resource(AdminClient.create(properties.asJava)) { admin =>
      val newTopics = topics -- admin.listTopics().names().get.asScala
      admin.createTopics(newTopics.map(NewTopic(_, 1, 1.toShort)).asJava).all().get
    }

  override def findPropertySources(environment: Environment): java.lang.Iterable[PropertySource] =
    BootstrapPropertySourceLocator.EMPTY_LOCATOR.findPropertySources(environment)
