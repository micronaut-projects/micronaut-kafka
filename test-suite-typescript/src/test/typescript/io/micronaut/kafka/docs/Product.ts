import { Serdeable } from "java:io.micronaut.serde.annotation";
import type { int } from "micronaut";

@Serdeable
export class Product {
    constructor(readonly name: string, readonly quantity: int) {
    }
}
