plugins {
    id("io.micronaut.internal.build.kafka-testsuite")
    id("io.micronaut.build.internal.typescript")
}

dependencies {
    typescriptCompiler(mnSerde.micronaut.serde.processor)

    // The Java helper in src/test/java (io.micronaut.kafka.docs.KafkaTestConfigurer) is processed by javac
    testAnnotationProcessor(platform(mn.micronaut.core.bom))
    testAnnotationProcessor(mn.micronaut.inject.java)

    testImplementation("io.micronaut:micronaut-context-typescript")
    testImplementation(mnTest.micronaut.test.junit5)
    testImplementation(projects.testSuiteKafkaUtils)
}
