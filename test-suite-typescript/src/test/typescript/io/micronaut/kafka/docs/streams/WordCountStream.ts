// tag::imports[]
import { ConfiguredStreamBuilder } from "java:io.micronaut.configuration.kafka.streams";
import { Factory } from "java:io.micronaut.context.annotation";
import { Named, Singleton } from "java:jakarta.inject";
import { ConsumerConfig } from "java:org.apache.kafka.clients.consumer";
import { Serdes } from "java:org.apache.kafka.common.serialization";
import { StreamsConfig } from "java:org.apache.kafka.streams";
import { Grouped, KStream, Materialized, Produced } from "java:org.apache.kafka.streams.kstream";
// end::imports[]
import { Requires } from "java:io.micronaut.context.annotation";

@Requires({ property: "spec.name", value: "WordCountStreamTest" })
// tag::clazz[]
@Factory
export class WordCountStream {
// end::clazz[]

    // tag::wordCountStream[]
    @Singleton
    @Named("word-count")
    wordCountStream(builder: ConfiguredStreamBuilder): KStream<string, string> { // <1>
        // set default serdes
        const props = builder.getConfiguration();
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.StringSerde);
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.StringSerde);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, "500");

        const source = builder.stream<string, string>("streams-plaintext-input"); // <2>

        const groupedByWord = source
            .flatMapValues(value => value.toLowerCase().split(/\W+/))
            .groupBy((key, word) => word, Grouped.with(Serdes.String(), Serdes.String()))
            // Store the result in a store for lookup later
            .count(Materialized.as("word-count-store-typescript")); // <3>

        groupedByWord
            // convert to stream
            .toStream()
            // send to output using specific serdes
            .to("streams-wordcount-output", Produced.with(Serdes.String(), Serdes.Long())); // <4>

        return source;
    }
    // end::wordCountStream[]

    // tag::namedStream[]
    @Singleton
    @Named("my-stream")
    myStream(@Named("my-stream") builder: ConfiguredStreamBuilder): KStream<string, string> {
        // end::namedStream[]
        // set default serdes
        const props = builder.getConfiguration();
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.StringSerde);
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.StringSerde);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, "500");

        const source = builder.stream<string, string>("named-word-count-input");
        const counts = source
            .flatMapValues(value => value.toLowerCase().split(" "))
            .groupBy((key, value) => value)
            .count();

        // need to override value serde to Long type
        counts.toStream().to("named-word-count-output", Produced.with(Serdes.String(), Serdes.Long()));
        return source;
    }

    // tag::myOtherStream[]
    @Singleton
    @Named("my-other-stream")
    myOtherKStream(@Named("my-other-stream") builder: ConfiguredStreamBuilder): KStream<string, string> {
        return builder.stream("my-other-stream");
    }
    // end::myOtherStream[]
}
