// tag::imports[]
import { KafkaClient, KafkaKey, Topic } from "java:io.micronaut.configuration.kafka.annotation";
import { provided } from "micronaut";
// end::imports[]
import { Requires } from "java:io.micronaut.context.annotation";

@Requires({ property: "spec.name", value: "QuickstartTest" })
// tag::clazz[]
@KafkaClient // <1>
export abstract class ProductClient {

    @Topic("my-products") // <2>
    sendProduct(@KafkaKey brand: string, name: string): Promise<void> { return provided(); } // <3>

    sendProductTo(@Topic topic: string, @KafkaKey brand: string, name: string): Promise<void> { return provided(); } // <4>
}
// end::clazz[]
