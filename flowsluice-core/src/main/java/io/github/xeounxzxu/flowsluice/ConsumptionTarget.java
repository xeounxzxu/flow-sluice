package io.github.xeounxzxu.flowsluice;

import java.util.Objects;

/**
 * One unit of consumption that can be paused and resumed: a destination (a Kafka topic, a RabbitMQ
 * queue) as consumed by one consumer group.
 *
 * <p>The group is part of the identity because several groups can read the same destination, and
 * pausing one group must not pause the others.
 */
public record ConsumptionTarget(String group, String destination) {

    public ConsumptionTarget {
        group = requireText(group, "group");
        destination = requireText(destination, "destination");
    }

    public static ConsumptionTarget of(String group, String destination) {
        return new ConsumptionTarget(group, destination);
    }

    private static String requireText(String value, String name) {
        Objects.requireNonNull(value, name);
        if (value.isBlank()) {
            throw new IllegalArgumentException(name + " must not be blank");
        }
        return value;
    }

    @Override
    public String toString() {
        return group + "/" + destination;
    }
}
