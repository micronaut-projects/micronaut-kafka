package io.micronaut.kafka.docs.producer.methods

import io.micronaut.serde.annotation.Serdeable

@Serdeable
case class Book(title: String)
