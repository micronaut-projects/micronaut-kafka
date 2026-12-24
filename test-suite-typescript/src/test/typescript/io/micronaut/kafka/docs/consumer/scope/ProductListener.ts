// tag::imports[]
import { KafkaListener, KafkaScope, OffsetReset, Topic } from "java:io.micronaut.configuration.kafka.annotation";
import { TaskExecutors } from "java:io.micronaut.scheduling";
import { ExecuteOn } from "java:io.micronaut.scheduling.annotation";
import { Inject } from "java:jakarta.inject";
import { UUID } from "java:java.util";
// end::imports[]
import { Requires } from "java:io.micronaut.context.annotation";

@Requires({ property: "spec.name", value: "ScopeTest" })
// tag::scope[]
@KafkaScope
export class ProductMetadata {
    private readonly correlationId = UUID.randomUUID().toString();

    getCorrelationId(): string {
        return this.correlationId;
    }
}
// end::scope[]

@Requires({ property: "spec.name", value: "ScopeTest" })
// tag::listener[]
@KafkaListener({ offsetReset: OffsetReset.EARLIEST })
export class ProductListener {

    @Inject private readonly productMetadata!: ProductMetadata;

    @Topic("products")
    @ExecuteOn(TaskExecutors.MESSAGE_CONSUMER)
    receive(product: string): void {
        console.log(`Received ${product} with correlation ${this.productMetadata.getCorrelationId()}`);
    }
}
// end::listener[]
