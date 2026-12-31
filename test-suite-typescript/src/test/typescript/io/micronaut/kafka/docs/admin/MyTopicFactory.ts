// tag::imports[]
import { Bean, Factory, Requires } from "java:io.micronaut.context.annotation";
import { AdminClient, CreateTopicsOptions, NewTopic } from "java:org.apache.kafka.clients.admin";
// end::imports[]

@Requires({ property: "spec.name", value: "MyTopicFactoryTest" })
// tag::clazz[]
@Requires({ bean: AdminClient })
@Factory
export class MyTopicFactory {

    @Bean
    options(): CreateTopicsOptions {
        return new CreateTopicsOptions().timeoutMs(5000).validateOnly(true).retryOnQuotaViolation(false);
    }

    @Bean
    topic1(): NewTopic {
        return new NewTopic("my-new-topic-1", 1, 1);
    }

    @Bean
    topic2(): NewTopic {
        return new NewTopic("my-new-topic-2", 2, 1);
    }
}
// end::clazz[]
