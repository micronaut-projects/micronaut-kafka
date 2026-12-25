package io.micronaut.kafka.docs.consumer.batch

import io.micronaut.serde.annotation.Serdeable

@Serdeable
case class Book(title: String)
