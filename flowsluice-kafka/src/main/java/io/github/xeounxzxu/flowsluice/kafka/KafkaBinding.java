package io.github.xeounxzxu.flowsluice.kafka;

import io.github.xeounxzxu.flowsluice.ConsumptionTarget;
import java.util.LinkedHashSet;
import java.util.Objects;
import java.util.Set;

/**
 * Ties one Spring Kafka listener container to the consumer group and topics FlowSluice controls.
 *
 * @param listenerId the {@code id} of the {@code @KafkaListener}, or the bean name of a container
 * @param group the consumer group, which is the identity stored in the policy table
 * @param topics the topics to control; each becomes one {@link ConsumptionTarget}
 */
public record KafkaBinding(String listenerId, String group, Set<String> topics) {

    public KafkaBinding {
        Objects.requireNonNull(listenerId, "listenerId");
        Objects.requireNonNull(group, "group");
        if (topics == null || topics.isEmpty()) {
            throw new IllegalArgumentException("Binding " + listenerId + " needs at least one topic");
        }
        topics = Set.copyOf(topics);
    }

    Set<ConsumptionTarget> targets() {
        Set<ConsumptionTarget> targets = new LinkedHashSet<>();
        topics.forEach(topic -> targets.add(ConsumptionTarget.of(group, topic)));
        return targets;
    }

    ConsumptionTarget target(String topic) {
        return ConsumptionTarget.of(group, topic);
    }
}
