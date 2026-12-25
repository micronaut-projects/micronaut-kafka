package io.micronaut.kafka.docs.consumer.topics;

import io.micronaut.context.annotation.Property;
import io.micronaut.json.JsonMapper;
import io.micronaut.kafka.docs.consumer.topics.FavoriteEventListener.FavoriteDeleted;
import io.micronaut.kafka.docs.consumer.topics.FavoriteEventListener.FavoriteEvent;
import io.micronaut.kafka.docs.consumer.topics.FavoriteEventListener.FavoriteSaved;
import io.micronaut.test.extensions.junit5.annotation.MicronautTest;
import org.junit.jupiter.api.Test;

import java.io.IOException;

import static org.junit.jupiter.api.Assertions.assertEquals;

@MicronautTest
@Property(name = "kafka.enabled", value = "false")
class FavoriteEventListenerTest {

    @Test
    void testEventTypes(JsonMapper jsonMapper) throws IOException {
        assertEquals(new FavoriteSaved("Ball"),
            jsonMapper.readValue("{\"type\":\"saved\",\"product\":\"Ball\"}", FavoriteEvent.class));
        assertEquals(new FavoriteDeleted("Ball"),
            jsonMapper.readValue("{\"type\":\"deleted\",\"product\":\"Ball\"}", FavoriteEvent.class));
    }
}
