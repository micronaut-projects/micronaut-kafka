package io.micronaut.kafka.docs.producer.inject

import io.micronaut.serde.annotation.Serdeable

@Serdeable
case class Book(title: String)
