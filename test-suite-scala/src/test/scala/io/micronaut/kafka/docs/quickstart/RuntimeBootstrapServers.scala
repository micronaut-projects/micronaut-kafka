package io.micronaut.kafka.docs.quickstart

// tag::imports[]
import io.micronaut.context.{ApplicationContextBuilder, ApplicationContextConfigurer}
import io.micronaut.context.annotation.ContextConfigurer

import java.util.Map as JMap
// end::imports[]

// tag::clazz[]
@ContextConfigurer
class RuntimeBootstrapServers extends ApplicationContextConfigurer {

  override def configure(builder: ApplicationContextBuilder): Unit =
    builder.properties(JMap.of("kafka.bootstrap.servers", resolveBootstrapServers()))

  private def resolveBootstrapServers(): String = "localhost:9092"
}
// end::clazz[]
