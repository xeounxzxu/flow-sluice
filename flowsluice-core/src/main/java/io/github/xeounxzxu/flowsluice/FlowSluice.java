package io.github.xeounxzxu.flowsluice;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.jspecify.annotations.Nullable;

/**
 * The entry point. It writes pause and resume decisions to the {@link PolicyStore} and runs the
 * reconcile loop that makes every {@link ConsumerAdapter} follow the store.
 *
 * <p>The loop is level-triggered: each tick reads the desired state of every managed target and
 * hands the whole picture to the adapters. A missed tick, a crash, or a rebalance therefore heals on
 * the next tick without replaying events.
 *
 * <p>When the store cannot be read, the last known desired state stays in force. A paused target
 * never resumes because the database went away.
 */
public final class FlowSluice implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(FlowSluice.class);

    private final PolicyStore store;
    private final List<ConsumerAdapter> adapters;
    private final DesiredState defaultState;
    private final Duration pollInterval;
    private final Set<ConsumptionTarget> targets;

    private final Object reconcileLock = new Object();
    private volatile Map<ConsumptionTarget, ConsumptionPolicy> lastPolicies = Map.of();
    private volatile Map<ConsumptionTarget, DesiredState> lastDesired = Map.of();
    private @Nullable ScheduledExecutorService scheduler;

    public FlowSluice(
            PolicyStore store, List<ConsumerAdapter> adapters, DesiredState defaultState, Duration pollInterval) {
        this.store = Objects.requireNonNull(store, "store");
        this.adapters = List.copyOf(adapters);
        this.defaultState = Objects.requireNonNull(defaultState, "defaultState");
        if (pollInterval.isNegative() || pollInterval.isZero()) {
            throw new IllegalArgumentException("pollInterval must be positive");
        }
        this.pollInterval = pollInterval;
        Set<ConsumptionTarget> all = new LinkedHashSet<>();
        for (ConsumerAdapter adapter : this.adapters) {
            all.addAll(adapter.targets());
        }
        this.targets = Set.copyOf(all);
    }

    /**
     * Runs one reconcile pass synchronously, then repeats it every poll interval on a background
     * thread. Call this before the consumers start so they join in the right state.
     */
    public synchronized void start() {
        if (scheduler != null) {
            return;
        }
        reconcile();
        scheduler = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "flowsluice-reconciler");
            thread.setDaemon(true);
            return thread;
        });
        long millis = pollInterval.toMillis();
        scheduler.scheduleWithFixedDelay(this::reconcileQuietly, millis, millis, TimeUnit.MILLISECONDS);
    }

    /** Stops the background loop. Consumers keep whatever state they had. */
    public synchronized void stop() {
        if (scheduler == null) {
            return;
        }
        scheduler.shutdownNow();
        scheduler = null;
    }

    @Override
    public void close() {
        stop();
    }

    /** Persists a pause for the target and applies it on this instance at once. */
    public ConsumptionPolicy pause(ConsumptionTarget target, @Nullable String updatedBy, @Nullable String reason) {
        return change(target, DesiredState.PAUSED, updatedBy, reason);
    }

    /** Persists a resume for the target and applies it on this instance at once. */
    public ConsumptionPolicy resume(ConsumptionTarget target, @Nullable String updatedBy, @Nullable String reason) {
        return change(target, DesiredState.RUNNING, updatedBy, reason);
    }

    private ConsumptionPolicy change(ConsumptionTarget target, DesiredState state, @Nullable String updatedBy, @Nullable String reason) {
        Objects.requireNonNull(target, "target");
        ConsumptionPolicy saved = store.save(target, state, updatedBy, reason);
        log.info("{} set to {} by {} ({})", target, state, updatedBy, reason);
        reconcile();
        return saved;
    }

    /**
     * Reads the store once and converges every adapter. Safe to call from any thread; passes do not
     * overlap.
     */
    public void reconcile() {
        synchronized (reconcileLock) {
            refreshDesired();
            for (ConsumerAdapter adapter : adapters) {
                Map<ConsumptionTarget, DesiredState> slice = new HashMap<>();
                for (ConsumptionTarget target : adapter.targets()) {
                    slice.put(target, lastDesired.get(target));
                }
                adapter.converge(slice);
            }
        }
    }

    private void refreshDesired() {
        Map<ConsumptionTarget, ConsumptionPolicy> policies;
        try {
            policies = store.findAll(targets);
        } catch (RuntimeException e) {
            if (lastDesired.isEmpty()) {
                log.warn("Policy store unavailable on first read; using default state {}", defaultState, e);
                lastDesired = desiredFrom(Map.of());
            } else {
                log.warn("Policy store unavailable; keeping last known desired state", e);
            }
            return;
        }
        lastPolicies = Map.copyOf(policies);
        lastDesired = desiredFrom(policies);
    }

    private Map<ConsumptionTarget, DesiredState> desiredFrom(Map<ConsumptionTarget, ConsumptionPolicy> policies) {
        Map<ConsumptionTarget, DesiredState> desired = new HashMap<>();
        for (ConsumptionTarget target : targets) {
            ConsumptionPolicy policy = policies.get(target);
            desired.put(target, policy == null ? defaultState : policy.desiredState());
        }
        return Map.copyOf(desired);
    }

    private void reconcileQuietly() {
        try {
            reconcile();
        } catch (RuntimeException e) {
            log.error("Reconcile pass failed", e);
        }
    }

    /** The targets managed on this instance. */
    public Set<ConsumptionTarget> targets() {
        return targets;
    }

    /** A snapshot of every managed target on this instance. */
    public List<TargetStatus> status() {
        Map<ConsumptionTarget, ObservedState> observed = new HashMap<>();
        for (ConsumerAdapter adapter : adapters) {
            observed.putAll(adapter.observe());
        }
        Map<ConsumptionTarget, DesiredState> desired = lastDesired;
        Map<ConsumptionTarget, ConsumptionPolicy> policies = lastPolicies;
        List<TargetStatus> result = new ArrayList<>();
        for (ConsumptionTarget target : targets) {
            result.add(new TargetStatus(
                    target,
                    desired.getOrDefault(target, defaultState),
                    observed.getOrDefault(target, ObservedState.UNASSIGNED),
                    policies.get(target)));
        }
        return result;
    }
}
