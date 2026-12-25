import { KafkaListener, Topic } from "java:io.micronaut.configuration.kafka.annotation";
import { Requires } from "java:io.micronaut.context.annotation";
import { MessageHeaders } from "java:io.micronaut.messaging";
import { String } from "java:java.lang";

@Requires({ property: "spec.name", value: "RetryTopicProductListenerTest" })
// tag::dlt[]
@KafkaListener("product-retry-dlt-group")
export class RetryTopicProductDltListener {

    @Topic("products-dlt")
    receive(product: string, headers: MessageHeaders): void {
        const originalTopic = headers.get("micronaut-kafka-original-topic", String).orElse("unknown");
        console.log(`Routing ${product} from ${originalTopic} to the dead letter topic`);
    }
}
// end::dlt[]
