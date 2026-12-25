import { BeforeKafkaStreamStart } from "java:io.micronaut.configuration.kafka.streams.event";
import { Requires, Value } from "java:io.micronaut.context.annotation";
import { ApplicationEventListener } from "java:io.micronaut.context.event";
import { TaskExecutors } from "java:io.micronaut.scheduling";
import { ExecuteOn } from "java:io.micronaut.scheduling.annotation";
import { Singleton } from "java:jakarta.inject";
import { AdminClient, AdminClientConfig, NewTopic } from "java:org.apache.kafka.clients.admin";

/** Creates the topics before the streams are started. */
@Requires({ property: "spec.name", value: "WordCountStreamTest" })
@Singleton
export class KafkaTestInitializer implements ApplicationEventListener.Required<BeforeKafkaStreamStart> {

    constructor(@Value("${kafka.bootstrap.servers}") private readonly bootstrapServers: string) {
    }

    // on the thread that starts the streams, which waits until the topics exist
    @ExecuteOn(TaskExecutors.BLOCKING)
    onApplicationEvent(event: BeforeKafkaStreamStart): void {
        const admin = AdminClient.create({ [AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG]: this.bootstrapServers });
        try {
            const existing = admin.listTopics().names().get();
            const missing = ["streams-plaintext-input", "named-word-count-input", "my-other-stream", "no-op-input"]
                .filter(name => !existing.contains(name))
                .map(name => new NewTopic(name, 1, 1));
            admin.createTopics(missing).all().get();
        } finally {
            admin.close();
        }
    }
}
