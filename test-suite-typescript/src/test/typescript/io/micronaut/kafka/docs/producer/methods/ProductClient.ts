import { KafkaClient, KafkaKey, Topic } from "java:io.micronaut.configuration.kafka.annotation";
import { Requires } from "java:io.micronaut.context.annotation";
import { MessageHeader } from "java:io.micronaut.messaging.annotation";
import { Header, Headers } from "java:org.apache.kafka.common.header";
import { provided } from "micronaut";

@Requires({ property: "spec.name", value: "ProductClientTest" })
@KafkaClient("product-client")
export abstract class ProductClient {

    // tag::key[]
    @Topic("my-products")
    sendProduct(@KafkaKey brand: string, name: string): Promise<void> { return provided(); }
    // end::key[]

    // tag::messageheader[]
    @Topic("my-products")
    sendProductWithHeader(@KafkaKey brand: string,
                          name: string,
                          @MessageHeader("My-Header") myHeader: string): Promise<void> { return provided(); }
    // end::messageheader[]

    // tag::collectionheaders[]
    @Topic("my-bicycles")
    sendBicycle(@KafkaKey brand: string, model: string, headers: Header[]): Promise<void> { return provided(); }
    // end::collectionheaders[]

    // tag::kafkaheaders[]
    @Topic("my-bicycles")
    sendBicycleWithHeaders(@KafkaKey brand: string, model: string, headers: Headers): Promise<void> { return provided(); }
    // end::kafkaheaders[]
}
