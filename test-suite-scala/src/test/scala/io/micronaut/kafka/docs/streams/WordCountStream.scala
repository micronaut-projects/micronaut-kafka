package io.micronaut.kafka.docs.streams

// tag::imports[]
import io.micronaut.configuration.kafka.streams.ConfiguredStreamBuilder
import io.micronaut.context.annotation.{Factory, Requires}
import jakarta.inject.{Named, Singleton}
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.common.serialization.Serdes
import org.apache.kafka.common.utils.Bytes
import org.apache.kafka.streams.StreamsConfig
import org.apache.kafka.streams.kstream.{Grouped, KStream, Materialized, Produced}
import org.apache.kafka.streams.state.KeyValueStore

import java.lang.Long as JLong
import scala.jdk.CollectionConverters.*
// end::imports[]

@Requires(property = "spec.name", value = "WordCountStreamTest")
// tag::clazz[]
@Factory
class WordCountStream {
// end::clazz[]

  // tag::wordCountStream[]
  @Singleton
  @Named("word-count")
  def wordCountStream(builder: ConfiguredStreamBuilder): KStream[String, String] = // <1>
    // set default serdes
    val props = builder.getConfiguration
    props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, classOf[Serdes.StringSerde].getName)
    props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, classOf[Serdes.StringSerde].getName)
    props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest")
    props.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, "500")

    val source = builder.stream[String, String]("streams-plaintext-input") // <2>

    val groupedByWord = source
      .flatMapValues[String](value => value.toLowerCase.split("\\W+").toList.asJava)
      .groupBy((_, word) => word, Grouped.`with`(Serdes.String, Serdes.String))
      // Store the result in a store for lookup later
      .count(Materialized.as[String, JLong, KeyValueStore[Bytes, Array[Byte]]]("word-count-store-scala")) // <3>

    groupedByWord
      // convert to stream
      .toStream
      // send to output using specific serdes
      .to("streams-wordcount-output", Produced.`with`(Serdes.String, Serdes.Long)) // <4>

    source
  // end::wordCountStream[]

  // tag::namedStream[]
  @Singleton
  @Named("my-stream")
  def myStream(@Named("my-stream") builder: ConfiguredStreamBuilder): KStream[String, String] =
    // end::namedStream[]
    // set default serdes
    val props = builder.getConfiguration
    props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, classOf[Serdes.StringSerde].getName)
    props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, classOf[Serdes.StringSerde].getName)
    props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest")
    props.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, "500")

    val source = builder.stream[String, String]("named-word-count-input")
    val counts = source
      .flatMapValues[String](value => value.toLowerCase.split(" ").toList.asJava)
      .groupBy((_, word) => word)
      .count()

    // need to override value serde to Long type
    counts.toStream.to("named-word-count-output", Produced.`with`(Serdes.String, Serdes.Long))
    source

  // tag::myOtherStream[]
  @Singleton
  @Named("my-other-stream")
  def myOtherKStream(@Named("my-other-stream") builder: ConfiguredStreamBuilder): KStream[String, String] =
    builder.stream("my-other-stream")
  // end::myOtherStream[]
}
