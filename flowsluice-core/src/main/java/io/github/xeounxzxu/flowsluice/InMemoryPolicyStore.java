package io.github.xeounxzxu.flowsluice;

import java.time.Clock;
import java.util.Collection;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import org.jspecify.annotations.Nullable;

/**
 * A {@link PolicyStore} that lives in one JVM. Use it for tests and local development. It does not
 * coordinate several instances and forgets everything on restart.
 */
public final class InMemoryPolicyStore implements PolicyStore {

    private final Map<ConsumptionTarget, ConsumptionPolicy> policies = new ConcurrentHashMap<>();
    private final Clock clock;

    public InMemoryPolicyStore() {
        this(Clock.systemUTC());
    }

    public InMemoryPolicyStore(Clock clock) {
        this.clock = clock;
    }

    @Override
    public Map<ConsumptionTarget, ConsumptionPolicy> findAll(Collection<ConsumptionTarget> targets) {
        Map<ConsumptionTarget, ConsumptionPolicy> found = new HashMap<>();
        for (ConsumptionTarget target : targets) {
            ConsumptionPolicy policy = policies.get(target);
            if (policy != null) {
                found.put(target, policy);
            }
        }
        return found;
    }

    @Override
    public ConsumptionPolicy save(ConsumptionTarget target, DesiredState desiredState, @Nullable String updatedBy, @Nullable String reason) {
        return policies.compute(target, (key, previous) -> new ConsumptionPolicy(
                key,
                desiredState,
                previous == null ? 1 : previous.version() + 1,
                clock.instant(),
                updatedBy,
                reason));
    }
}
