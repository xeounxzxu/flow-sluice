package io.github.xeounxzxu.flowsluice;

import java.util.Collection;
import java.util.Map;
import org.jspecify.annotations.Nullable;

/**
 * SPI for the durable source of truth. Every application instance reads the same store, which is
 * how a pause issued on one instance reaches all of them.
 */
public interface PolicyStore {

    /**
     * Returns the stored policies for the given targets. A target with no stored policy is absent
     * from the result.
     *
     * @throws PolicyStoreException if the store cannot be read
     */
    Map<ConsumptionTarget, ConsumptionPolicy> findAll(Collection<ConsumptionTarget> targets);

    /**
     * Creates or replaces the policy for a target and returns it with its new version. Writing the
     * same desired state twice is allowed and still bumps the version.
     *
     * @throws PolicyStoreException if the store cannot be written
     */
    ConsumptionPolicy save(ConsumptionTarget target, DesiredState desiredState, @Nullable String updatedBy, @Nullable String reason);
}
