import { Serdeable } from "java:io.micronaut.serde.annotation";

@Serdeable
export class Book {
    constructor(readonly title: string) {
    }
}
