package io.micronaut.kafka.docs.consumer.topics

import io.micronaut.context.annotation.Property
import io.micronaut.json.JsonMapper
import io.micronaut.kafka.docs.consumer.topics.FavoriteEventListener.FavoriteDeleted
import io.micronaut.kafka.docs.consumer.topics.FavoriteEventListener.FavoriteEvent
import io.micronaut.kafka.docs.consumer.topics.FavoriteEventListener.FavoriteSaved
import io.micronaut.test.extensions.spock.annotation.MicronautTest
import jakarta.inject.Inject
import spock.lang.Specification

@MicronautTest
@Property(name = 'kafka.enabled', value = 'false')
class FavoriteEventListenerSpec extends Specification {

    @Inject
    JsonMapper jsonMapper

    void "the JSON of a #type event is read as #eventType.simpleName"() {
        when:
        FavoriteEvent event = jsonMapper.readValue("""{"type":"$type","product":"Ball"}""".toString(), FavoriteEvent)

        then:
        event.class == eventType
        event.product == 'Ball'

        where:
        type      || eventType
        'saved'   || FavoriteSaved
        'deleted' || FavoriteDeleted
    }
}
