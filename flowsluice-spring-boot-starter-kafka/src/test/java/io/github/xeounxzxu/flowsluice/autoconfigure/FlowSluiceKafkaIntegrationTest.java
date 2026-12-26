package io.github.xeounxzxu.flowsluice.autoconfigure;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.github.xeounxzxu.flowsluice.ConsumptionTarget;
import io.github.xeounxzxu.flowsluice.FlowSluice;
import io.github.xeounxzxu.flowsluice.ObservedState;
import io.github.xeounxzxu.flowsluice.TargetStatus;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Bean;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.context.EmbeddedKafka;

/**
 * Runs the starter as a user would: an unchanged {@code @KafkaListener}, a DataSource, and the
 * {@code flowsluice.*} properties. The poll interval is one hour, so every pause observed here comes
 * from the explicit API call or the rebalance guard, never from a background tick.
 */
@SpringBootTest(properties = {
    "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
    "spring.kafka.consumer.auto-offset-reset=earliest",
    "spring.datasource.url=jdbc:h2:mem:it;DB_CLOSE_DELAY=-1",
    "flowsluice.poll-interval=1h",
    "flowsluice.kafka.bindings[0].listener-id=eventConsumer",
    "flowsluice.kafka.bindings[0].group-id=event-group",
    "flowsluice.kafka.bindings[0].destinations=topic-a,topic-b",
    "flowsluice.kafka.bindings[1].listener-id=lateConsumer",
    "flowsluice.kafka.bindings[1].group-id=late-group",
    "flowsluice.kafka.bindings[1].destinations=topic-c",
})
@EmbeddedKafka(partitions = 3, topics = {"topic-a", "topic-b", "topic-c"})
class FlowSluiceKafkaIntegrationTest {

    private static final ConsumptionTarget TOPIC_A = ConsumptionTarget.of("event-group", "topic-a");
    private static final ConsumptionTarget TOPIC_C = ConsumptionTarget.of("late-group", "topic-c");
    private static final Duration QUIET_PERIOD = Duration.ofSeconds(3);

    @Autowired FlowSluice flowSluice;
    @Autowired KafkaTemplate<String, String> kafka;
    @Autowired KafkaListenerEndpointRegistry registry;
    @Autowired JdbcTemplate jdbc;
    @Autowired Listeners listeners;

    @Test
    void pausedTopicHoldsItsRecordsWhileOthersFlowAndDeliversThemAllOnResume() throws Exception {
        await().until(() -> state(TOPIC_A) == ObservedState.RUNNING);

        flowSluice.pause(TOPIC_A, "it", "test");
        await().until(() -> state(TOPIC_A) == ObservedState.PAUSED);
        Set<String> sentToA = send("topic-a", "a", 30);
        Set<String> sentToB = send("topic-b", "b", 30);

        await().until(() -> values(listeners.events, "topic-b").containsAll(sentToB));
        Thread.sleep(QUIET_PERIOD.toMillis());
        assertThat(values(listeners.events, "topic-a")).isEmpty();
        assertThat(jdbc.queryForObject(
                "SELECT desired_state FROM flowsluice_policy WHERE consumer_group = 'event-group'"
                        + " AND destination = 'topic-a'", String.class)).isEqualTo("PAUSED");

        flowSluice.resume(TOPIC_A, "it", "test");

        await().until(() -> values(listeners.events, "topic-a").size() >= sentToA.size());
        List<String> receivedA = listeners.events.stream()
                .filter(r -> r.topic().equals("topic-a")).map(ConsumerRecord::value).toList();
        assertThat(receivedA).hasSize(sentToA.size()).containsExactlyInAnyOrderElementsOf(sentToA);
        assertThat(state(TOPIC_A)).isEqualTo(ObservedState.RUNNING);
    }

    @Test
    void partitionsAssignedWhilePausedNeverDeliverUntilResume() throws Exception {
        flowSluice.pause(TOPIC_C, "it", "before start");
        Set<String> sent = send("topic-c", "c", 30);

        registry.getListenerContainer("lateConsumer").start();
        await().until(() -> state(TOPIC_C) == ObservedState.PAUSED);
        Thread.sleep(QUIET_PERIOD.toMillis());
        assertThat(listeners.late).isEmpty();

        flowSluice.resume(TOPIC_C, "it", "after start");

        await().until(() -> listeners.late.size() >= sent.size());
        assertThat(listeners.late.stream().map(ConsumerRecord::value).toList())
                .hasSize(sent.size()).containsExactlyInAnyOrderElementsOf(sent);
    }

    private ObservedState state(ConsumptionTarget target) {
        return flowSluice.status().stream()
                .filter(s -> s.target().equals(target))
                .map(TargetStatus::observed)
                .findFirst().orElseThrow();
    }

    private Set<String> send(String topic, String prefix, int count) throws Exception {
        Set<String> values = IntStream.range(0, count).mapToObj(i -> prefix + i).collect(Collectors.toSet());
        for (String value : values) {
            kafka.send(topic, value, value).get();
        }
        return values;
    }

    private static Set<String> values(List<ConsumerRecord<String, String>> records, String topic) {
        return records.stream().filter(r -> r.topic().equals(topic)).map(ConsumerRecord::value).collect(Collectors.toSet());
    }

    @SpringBootApplication
    static class TestApp {
        @Bean
        Listeners listeners() {
            return new Listeners();
        }
    }

    /** Plain listeners with nothing FlowSluice-specific in them. */
    static class Listeners {
        final List<ConsumerRecord<String, String>> events = new CopyOnWriteArrayList<>();
        final List<ConsumerRecord<String, String>> late = new CopyOnWriteArrayList<>();

        @KafkaListener(id = "eventConsumer", groupId = "event-group", topics = {"topic-a", "topic-b"}, concurrency = "3")
        void onEvent(ConsumerRecord<String, String> record) {
            events.add(record);
        }

        @KafkaListener(id = "lateConsumer", groupId = "late-group", topics = "topic-c", concurrency = "2",
                autoStartup = "false")
        void onLate(ConsumerRecord<String, String> record) {
            late.add(record);
        }
    }
}
