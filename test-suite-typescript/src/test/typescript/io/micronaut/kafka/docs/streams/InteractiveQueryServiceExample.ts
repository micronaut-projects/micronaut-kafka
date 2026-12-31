// tag::imports[]
import { InteractiveQueryService } from "java:io.micronaut.configuration.kafka.streams";
import { Singleton } from "java:jakarta.inject";
import { QueryableStoreTypes } from "java:org.apache.kafka.streams.state";
import type { bytes, long } from "micronaut";
// end::imports[]
import { Requires } from "java:io.micronaut.context.annotation";

@Requires({ property: "spec.name", value: "WordCountStreamTest" })
// tag::clazz[]
/**
 * Example service that uses the InteractiveQueryService in a reusable way.  This is only intended as an example.
 */
@Singleton
export class InteractiveQueryServiceExample {

    constructor(private readonly interactiveQueryService: InteractiveQueryService) {
    }

    /**
     * Method to get the word state store and word count from the store using the interactive query service.
     *
     * @param stateStore the name of the state store ie "foo-store"
     * @param word       the key to get, in this case the word as the stream and ktable have been grouped by word
     * @return the count of the word in the store
     */
    getWordCount(stateStore: string, word: string): long {
        const queryableStore = this.interactiveQueryService.getQueryableStore(
            stateStore, QueryableStoreTypes.keyValueStore<string, long>());
        return queryableStore.map(store => store.get(word)).orElse(0);
    }

    /**
     * Method to get a byte array from a state store using the interactive query service.
     *
     * @param stateStore the name of the state store ie "bar-store"
     * @param blobName   the key to get, in this case the name of the blob
     * @return the bytes stored in the state store
     */
    getBytes(stateStore: string, blobName: string): bytes | null {
        const queryableStore = this.interactiveQueryService.getQueryableStore(
            stateStore, QueryableStoreTypes.keyValueStore<string, bytes>());
        return queryableStore.map(store => store.get(blobName)).orElse(null);
    }

    /**
     * Method to get value V by key K.
     *
     * @param stateStore the name of the state store ie "baz-store"
     * @param name       the key to get
     * @return the value of type V stored in the state store
     */
    getGenericKeyValue<K, V>(stateStore: string, name: K): V | null {
        const queryableStore = this.interactiveQueryService.getQueryableStore(
            stateStore, QueryableStoreTypes.keyValueStore<K, V>());
        return queryableStore.map(store => store.get(name)).orElse(null);
    }
}
// end::clazz[]
