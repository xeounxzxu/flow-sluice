package io.github.xeounxzxu.flowsluice;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;

class FlowSluiceTest {

    private static final ConsumptionTarget A = ConsumptionTarget.of("group", "topic-a");
    private static final ConsumptionTarget B = ConsumptionTarget.of("group", "topic-b");

    private final InMemoryPolicyStore memory = new InMemoryPolicyStore();
    private final FlakyStore store = new FlakyStore(memory);
    private final RecordingAdapter adapter = new RecordingAdapter(Set.of(A, B));
    private final FlowSluice sluice = new FlowSluice(store, List.of(adapter), DesiredState.RUNNING, Duration.ofHours(1));

    @Test
    void targetsWithoutPolicyFollowTheDefault() {
        sluice.reconcile();

        assertThat(adapter.applied).containsEntry(A, DesiredState.RUNNING).containsEntry(B, DesiredState.RUNNING);
    }

    @Test
    void pauseIsPersistedAndAppliedOnlyToItsTarget() {
        ConsumptionPolicy policy = sluice.pause(A, "ops", "downstream outage");

        assertThat(policy.version()).isEqualTo(1);
        assertThat(memory.findAll(List.of(A))).containsKey(A);
        assertThat(adapter.applied).containsEntry(A, DesiredState.PAUSED).containsEntry(B, DesiredState.RUNNING);
    }

    @Test
    void resumeAfterPauseRunsAgainAndBumpsVersion() {
        sluice.pause(A, "ops", null);
        ConsumptionPolicy policy = sluice.resume(A, "ops", null);

        assertThat(policy.version()).isEqualTo(2);
        assertThat(adapter.applied).containsEntry(A, DesiredState.RUNNING);
    }

    @Test
    void writesFromAnotherInstanceArriveOnTheNextReconcile() {
        sluice.reconcile();
        memory.save(B, DesiredState.PAUSED, "other-instance", null);

        sluice.reconcile();

        assertThat(adapter.applied).containsEntry(B, DesiredState.PAUSED);
    }

    @Test
    void storeOutageKeepsThePausedTargetPaused() {
        sluice.pause(A, "ops", null);
        store.down = true;

        sluice.reconcile();

        assertThat(adapter.applied).containsEntry(A, DesiredState.PAUSED);
    }

    @Test
    void storeOutageOnFirstReadUsesTheDefault() {
        store.down = true;

        sluice.reconcile();

        assertThat(adapter.applied).containsEntry(A, DesiredState.RUNNING);
    }

    @Test
    void statusCombinesDesiredObservedAndPolicy() {
        sluice.pause(A, "ops", "maintenance");

        TargetStatus a = sluice.status().stream().filter(s -> s.target().equals(A)).findFirst().orElseThrow();

        assertThat(a.desired()).isEqualTo(DesiredState.PAUSED);
        assertThat(a.observed()).isEqualTo(ObservedState.PAUSED);
        assertThat(a.policy()).isNotNull();
        assertThat(a.policy().reason()).isEqualTo("maintenance");
    }

    private static final class FlakyStore implements PolicyStore {
        private final PolicyStore delegate;
        private volatile boolean down;

        FlakyStore(PolicyStore delegate) {
            this.delegate = delegate;
        }

        @Override
        public Map<ConsumptionTarget, ConsumptionPolicy> findAll(Collection<ConsumptionTarget> targets) {
            if (down) {
                throw new PolicyStoreException("down", null);
            }
            return delegate.findAll(targets);
        }

        @Override
        public ConsumptionPolicy save(ConsumptionTarget target, DesiredState state, String by, String reason) {
            return delegate.save(target, state, by, reason);
        }
    }

    private static final class RecordingAdapter implements ConsumerAdapter {
        private final Set<ConsumptionTarget> targets;
        private final Map<ConsumptionTarget, DesiredState> applied = new HashMap<>();

        RecordingAdapter(Set<ConsumptionTarget> targets) {
            this.targets = targets;
        }

        @Override
        public Set<ConsumptionTarget> targets() {
            return targets;
        }

        @Override
        public void converge(Map<ConsumptionTarget, DesiredState> desired) {
            applied.putAll(desired);
        }

        @Override
        public Map<ConsumptionTarget, ObservedState> observe() {
            Map<ConsumptionTarget, ObservedState> observed = new HashMap<>();
            applied.forEach((target, state) ->
                    observed.put(target, state == DesiredState.PAUSED ? ObservedState.PAUSED : ObservedState.RUNNING));
            return observed;
        }
    }
}
