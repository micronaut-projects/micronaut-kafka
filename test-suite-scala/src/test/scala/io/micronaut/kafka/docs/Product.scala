package io.micronaut.kafka.docs

import io.micronaut.serde.annotation.Serdeable

@Serdeable
case class Product(name: String, quantity: Int)
