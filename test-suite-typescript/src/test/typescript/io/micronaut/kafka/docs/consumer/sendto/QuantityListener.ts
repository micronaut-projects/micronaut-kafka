import { KafkaKey, KafkaListener, OffsetReset, Topic } from "java:io.micronaut.configuration.kafka.annotation";
import { Requires } from "java:io.micronaut.context.annotation";
import { OneObject } from "java:io.micronaut.context.typescript";
import type { int } from "micronaut";

@Requires({ property: "spec.name", value: "SendToProductListenerTest" })
@OneObject
@KafkaListener({ offsetReset: OffsetReset.EARLIEST })
export class QuantityListener {
    readonly quantities: string[] = [];

    @Topic("product-quantities")
    receive(@KafkaKey brand: string, quantity: int): void {
        this.quantities.push(`${brand}|${quantity}`);
    }
}
