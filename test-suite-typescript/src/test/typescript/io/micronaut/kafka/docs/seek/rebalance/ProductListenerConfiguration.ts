import { Requires } from "java:io.micronaut.context.annotation";
import { OneObject } from "java:io.micronaut.context.typescript";
import { PostConstruct } from "java:jakarta.annotation";
import { Singleton } from "java:jakarta.inject";
import { PRODUCT_0, PRODUCT_1 } from "../../Products";
import { ProductClient } from "./ProductClient";

@Requires({ property: "spec.name", value: "ConsumerRebalanceListenerTest" })
@OneObject
@Singleton
export class ProductListenerConfiguration {

    constructor(private readonly producer: ProductClient) {
    }

    // Records are produced before ProductListener rebalances
    @PostConstruct
    async produce(): Promise<void> {
        await this.producer.produce(PRODUCT_0);
        await this.producer.produce(PRODUCT_1);
    }
}
