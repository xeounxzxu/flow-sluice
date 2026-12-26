package io.github.xeounxzxu.flowsluice;

import org.jspecify.annotations.Nullable;


/**
 * What FlowSluice knows about one target on this instance.
 *
 * @param desired the desired state the reconciler last applied
 * @param observed what the consumer is doing right now
 * @param policy the policy last read from the store; {@code null} when none was ever stored
 */
public record TargetStatus(
        ConsumptionTarget target, DesiredState desired, ObservedState observed, @Nullable ConsumptionPolicy policy) {}
