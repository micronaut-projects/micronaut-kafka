package io.micronaut.kafka.docs.streams

// tag::imports[]
import io.micronaut.configuration.kafka.streams.InteractiveQueryService
import io.micronaut.context.annotation.Requires
import jakarta.inject.Singleton
import org.apache.kafka.streams.state.{QueryableStoreTypes, ReadOnlyKeyValueStore}

import scala.jdk.OptionConverters.*
// end::imports[]

@Requires(property = "spec.name", value = "WordCountStreamTest")
// tag::clazz[]
/**
 * Example service that uses the InteractiveQueryService in a reusable way.  This is only intended as an example.
 */
@Singleton
class InteractiveQueryServiceExample(interactiveQueryService: InteractiveQueryService) {

  /**
   * Method to get the word state store and word count from the store using the interactive query service.
   *
   * @param stateStore the name of the state store ie "foo-store"
   * @param word       the key to get, in this case the word as the stream and ktable have been grouped by word
   * @return the count of the word in the store
   */
  def getWordCount(stateStore: String, word: String): Long =
    getGenericKeyValue[String, java.lang.Long](stateStore, word).fold(0L)(_.longValue)

  /**
   * Method to get byte array from a state store using the interactive query service.
   *
   * @param stateStore the name of the state store ie "bar-store"
   * @param blobName   the key to get, in this case the name of the blob
   * @return the bytes stored in the state store, if there are any
   */
  def getBytes(stateStore: String, blobName: String): Option[Array[Byte]] =
    getGenericKeyValue[String, Array[Byte]](stateStore, blobName)

  /**
   * Method to get value V by key K.
   *
   * @param stateStore the name of the state store ie "baz-store"
   * @param name       the key to get
   * @return the value of type V stored in the state store, if there is one
   */
  def getGenericKeyValue[K, V](stateStore: String, name: K): Option[V] =
    interactiveQueryService
      .getQueryableStore[ReadOnlyKeyValueStore[K, V]](stateStore, QueryableStoreTypes.keyValueStore[K, V]())
      .toScala
      .flatMap(store => Option(store.get(name)))
}
// end::clazz[]
