import { ApplicationContext } from "java:io.micronaut.context";
import { Property } from "java:io.micronaut.context.annotation";
import { MicronautTest } from "java:io.micronaut.test.extensions.junit5.annotation";
import { Inject } from "java:jakarta.inject";
import { Test } from "java:org.junit.jupiter.api";
import { ProductClient } from "./ProductClient";

@MicronautTest({ environments: ["kafka"] })
@Property({ name: "spec.name", value: "QuickstartTest" })
export class QuickstartTest {
    @Inject private readonly applicationContext!: ApplicationContext;

    @Test
    async testSendProduct(): Promise<void> {
        const { applicationContext } = this;
        // tag::quickstart[]
        const client = applicationContext.getBean(ProductClient);
        await client.sendProduct("Nike", "Blue Trainers");
        // end::quickstart[]
    }
}
