package io.github.xeounxzxu.flowsluice;

import java.time.Instant;
import java.util.Objects;
import org.jspecify.annotations.Nullable;

/**
 * A persisted decision about one target.
 *
 * @param version increases by one on every write, so readers can tell two decisions apart
 * @param updatedBy who made the decision; free text such as a user name or a job name
 * @param reason why the decision was made; may be {@code null}
 */
public record ConsumptionPolicy(
        ConsumptionTarget target,
        DesiredState desiredState,
        long version,
        Instant updatedAt,
        @Nullable String updatedBy,
        @Nullable String reason) {

    public ConsumptionPolicy {
        Objects.requireNonNull(target, "target");
        Objects.requireNonNull(desiredState, "desiredState");
        Objects.requireNonNull(updatedAt, "updatedAt");
    }
}
