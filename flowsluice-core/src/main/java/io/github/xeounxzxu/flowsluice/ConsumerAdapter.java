package io.github.xeounxzxu.flowsluice;

import java.util.Map;
import java.util.Set;

/**
 * SPI that connects FlowSluice to one messaging client, such as Spring Kafka listener containers.
 *
 * <p>The reconciler calls {@link #converge(Map)} on every tick with the full desired state of every
 * target this adapter manages. Implementations must be idempotent: applying the same map twice
 * changes nothing the second time. Implementations must also keep the latest map, so that targets
 * that become assigned later (for example after a Kafka rebalance) start in the right state.
 */
public interface ConsumerAdapter {

    /** The targets this adapter manages. The set must not change after startup. */
    Set<ConsumptionTarget> targets();

    /** Moves every managed target toward its desired state. */
    void converge(Map<ConsumptionTarget, DesiredState> desired);

    /** Reports what each managed target is doing on this instance right now. */
    Map<ConsumptionTarget, ObservedState> observe();
}
