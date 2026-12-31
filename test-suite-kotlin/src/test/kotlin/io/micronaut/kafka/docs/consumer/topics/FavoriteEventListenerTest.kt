package io.micronaut.kafka.docs.consumer.topics

import io.micronaut.context.annotation.Property
import io.micronaut.json.JsonMapper
import io.micronaut.test.extensions.junit5.annotation.MicronautTest
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test

@MicronautTest
@Property(name = "kafka.enabled", value = "false")
class FavoriteEventListenerTest {

    @Test
    fun testEventTypes(jsonMapper: JsonMapper) {
        assertEquals(
            FavoriteSaved("Ball"),
            jsonMapper.readValue("""{"type":"saved","product":"Ball"}""", FavoriteEvent::class.java)
        )
        assertEquals(
            FavoriteDeleted("Ball"),
            jsonMapper.readValue("""{"type":"deleted","product":"Ball"}""", FavoriteEvent::class.java)
        )
    }
}
