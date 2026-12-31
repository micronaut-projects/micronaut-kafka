import { OneObject } from "java:io.micronaut.context.typescript";
import { Singleton } from "java:jakarta.inject";
import { Product } from "../Product";

/** What a listener has received, whatever thread or event loop it ran on. */
@OneObject
@Singleton
export class ProcessedProducts {
    private readonly products: Product[] = [];

    add(product: Product): void {
        this.products.push(product);
    }

    names(): string[] {
        return this.products.map(product => product.name);
    }
}
