package io.github.xeounxzxu.flowsluice.kafka;

import io.github.xeounxzxu.flowsluice.ConsumerAdapter;
import io.github.xeounxzxu.flowsluice.ConsumptionTarget;
import io.github.xeounxzxu.flowsluice.DesiredState;
import io.github.xeounxzxu.flowsluice.ObservedState;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.ApplicationListener;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.event.ConsumerStartingEvent;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.kafka.listener.ConsumerAwareRebalanceListener;
import org.springframework.kafka.listener.ListenerContainerRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.jspecify.annotations.Nullable;

/**
 * Pauses and resumes topics on Spring Kafka listener containers, partition by partition.
 *
 * <p>Pausing keeps the consumer in its group: it still polls and heartbeats, so the group does not
 * rebalance and no offset moves. Records already fetched for a paused partition are discarded by
 * the client and fetched again after the resume, so nothing is skipped.
 *
 * <p>A rebalance or a container start can hand a consumer a partition of a paused topic. To cover
 * that, the adapter files a pause request for every known partition of a paused topic on every
 * child container, assigned or not, and files them again on each new consumer as it starts (see
 * {@link #onApplicationEvent}). Spring Kafka pauses requested partitions inside the assignment
 * callback, before the poll that triggered the rebalance returns any record from them. Partitions
 * are known from topic metadata read at startup and from every assignment seen since.
 *
 * <p>Register the adapter as a Spring bean so it receives {@link ConsumerStartingEvent}s. The
 * Spring Boot starter does this.
 */
public final class KafkaConsumerAdapter implements ConsumerAdapter, ApplicationListener<ConsumerStartingEvent> {

    private static final Logger log = LoggerFactory.getLogger(KafkaConsumerAdapter.class);

    private final ListenerContainerRegistry registry;
    private final @Nullable KafkaAdmin admin;
    private final List<KafkaBinding> bindings;
    private final Set<ConsumptionTarget> targets;
    private final Set<TopicPartition> knownPartitions = ConcurrentHashMap.newKeySet();
    private volatile Map<ConsumptionTarget, DesiredState> desired = Map.of();

    /**
     * @param admin reads the partitions of every bound topic at startup; may be {@code null}, in
     *     which case partitions are learned from assignments only and the first assignment of a
     *     paused topic can deliver one poll of records
     */
    public KafkaConsumerAdapter(ListenerContainerRegistry registry, @Nullable KafkaAdmin admin, List<KafkaBinding> bindings) {
        this.registry = registry;
        this.admin = admin;
        this.bindings = List.copyOf(bindings);
        Set<ConsumptionTarget> all = new LinkedHashSet<>();
        for (KafkaBinding binding : this.bindings) {
            for (ConsumptionTarget target : binding.targets()) {
                if (!all.add(target)) {
                    throw new IllegalArgumentException(target + " is bound more than once");
                }
            }
        }
        this.targets = Set.copyOf(all);
    }

    /**
     * Checks every binding against the registry, reads topic metadata, and installs the rebalance
     * listener that learns new partitions. Call it after the listener containers are registered
     * and before they start.
     *
     * @throws IllegalStateException if a binding names a listener that does not exist or a topic
     *     the listener does not subscribe to
     */
    public void install() {
        for (KafkaBinding binding : bindings) {
            MessageListenerContainer container = container(binding);
            String[] subscribed = container.getContainerProperties().getTopics();
            if (subscribed != null) {
                Set<String> missing = new LinkedHashSet<>(binding.topics());
                Arrays.asList(subscribed).forEach(missing::remove);
                if (!missing.isEmpty()) {
                    throw new IllegalStateException("Listener " + binding.listenerId()
                            + " does not subscribe to " + missing + "; it subscribes to " + Arrays.toString(subscribed));
                }
            }
            ConsumerRebalanceListener existing = container.getContainerProperties().getConsumerRebalanceListener();
            container.getContainerProperties().setConsumerRebalanceListener(new LearningRebalanceListener(binding, existing));
            if (container.isRunning()) {
                log.warn("Listener {} was already running when FlowSluice started", binding.listenerId());
            }
        }
        readPartitionMetadata();
    }

    private void readPartitionMetadata() {
        if (admin == null) {
            return;
        }
        Set<String> topics = new LinkedHashSet<>();
        bindings.forEach(binding -> topics.addAll(binding.topics()));
        try {
            Map<String, TopicDescription> descriptions = admin.describeTopics(topics.toArray(String[]::new));
            descriptions.values().forEach(description -> description.partitions().forEach(
                    partition -> knownPartitions.add(new TopicPartition(description.name(), partition.partition()))));
        } catch (RuntimeException e) {
            log.warn("Could not read partitions of {}; they will be learned from assignments", topics, e);
        }
    }

    @Override
    public Set<ConsumptionTarget> targets() {
        return targets;
    }

    @Override
    public void converge(Map<ConsumptionTarget, DesiredState> desired) {
        this.desired = Map.copyOf(desired);
        for (KafkaBinding binding : bindings) {
            List<MessageListenerContainer> leaves = leaves(container(binding));
            for (TopicPartition partition : knownPartitions) {
                if (binding.topics().contains(partition.topic())) {
                    boolean pause = stateOf(binding.target(partition.topic())) == DesiredState.PAUSED;
                    leaves.forEach(leaf -> request(leaf, partition, pause));
                }
            }
        }
    }

    /**
     * Files pause requests on a consumer that is about to poll for the first time. Spring Kafka
     * creates new child containers on every start, and they begin with no requests. This event
     * arrives on the consumer thread before its first poll, so the requests are in place when the
     * first partitions are assigned.
     */
    @Override
    public void onApplicationEvent(ConsumerStartingEvent event) {
        MessageListenerContainer parent = event.getContainer(MessageListenerContainer.class);
        MessageListenerContainer child = event.getSource(MessageListenerContainer.class);
        for (KafkaBinding binding : bindings) {
            if (binding.listenerId().equals(parent.getListenerId())) {
                for (TopicPartition partition : knownPartitions) {
                    if (binding.topics().contains(partition.topic())) {
                        request(child, partition, stateOf(binding.target(partition.topic())) == DesiredState.PAUSED);
                    }
                }
            }
        }
    }

    private static void request(MessageListenerContainer leaf, TopicPartition partition, boolean pause) {
        boolean requested = leaf.isPartitionPauseRequested(partition);
        if (pause && !requested) {
            leaf.pausePartition(partition);
        } else if (!pause && requested) {
            leaf.resumePartition(partition);
        }
    }

    @Override
    public Map<ConsumptionTarget, ObservedState> observe() {
        Map<ConsumptionTarget, ObservedState> observed = new HashMap<>();
        for (KafkaBinding binding : bindings) {
            List<MessageListenerContainer> leaves = leaves(container(binding));
            for (String topic : binding.topics()) {
                ConsumptionTarget target = binding.target(topic);
                observed.put(target, observe(leaves, topic, stateOf(target)));
            }
        }
        return observed;
    }

    private static ObservedState observe(List<MessageListenerContainer> leaves, String topic, DesiredState desired) {
        int assigned = 0;
        int paused = 0;
        for (MessageListenerContainer leaf : leaves) {
            Collection<TopicPartition> partitions = leaf.getAssignedPartitions();
            if (partitions == null) {
                continue;
            }
            for (TopicPartition partition : partitions) {
                if (partition.topic().equals(topic)) {
                    assigned++;
                    paused += leaf.isPartitionPaused(partition) ? 1 : 0;
                }
            }
        }
        if (assigned == 0) {
            return ObservedState.UNASSIGNED;
        }
        if (desired == DesiredState.PAUSED) {
            return paused == assigned ? ObservedState.PAUSED : ObservedState.PAUSING;
        }
        return paused == 0 ? ObservedState.RUNNING : ObservedState.RESUMING;
    }

    private DesiredState stateOf(ConsumptionTarget target) {
        return desired.getOrDefault(target, DesiredState.RUNNING);
    }

    private MessageListenerContainer container(KafkaBinding binding) {
        MessageListenerContainer container = registry.getListenerContainer(binding.listenerId());
        if (container == null) {
            throw new IllegalStateException("No Kafka listener container with id '" + binding.listenerId()
                    + "'. Set id = \"" + binding.listenerId() + "\" on the @KafkaListener.");
        }
        return container;
    }

    /** A concurrent container runs one child container, and one consumer, per thread. */
    private static List<MessageListenerContainer> leaves(MessageListenerContainer container) {
        if (container instanceof ConcurrentMessageListenerContainer<?, ?> concurrent) {
            return new ArrayList<>(concurrent.getContainers());
        }
        return List.of(container);
    }

    /**
     * Records partitions this adapter had not seen, such as partitions added to a topic at runtime.
     * Spring Kafka has already applied pause requests by the time this runs, so a new partition of a
     * paused topic is requested here and paused before the next poll.
     */
    private final class LearningRebalanceListener implements ConsumerAwareRebalanceListener {

        private final KafkaBinding binding;
        private final ConsumerAwareRebalanceListener delegate;

        LearningRebalanceListener(KafkaBinding binding, ConsumerRebalanceListener existing) {
            this.binding = binding;
            this.delegate = asConsumerAware(existing);
        }

        @Override
        public void onPartitionsAssigned(Consumer<?, ?> consumer, Collection<TopicPartition> partitions) {
            for (TopicPartition partition : partitions) {
                if (binding.topics().contains(partition.topic()) && knownPartitions.add(partition)
                        && stateOf(binding.target(partition.topic())) == DesiredState.PAUSED) {
                    leaves(registry.getListenerContainer(binding.listenerId()))
                            .forEach(leaf -> leaf.pausePartition(partition));
                    log.warn("Learned new partition {} of paused listener {}; it pauses before the next poll",
                            partition, binding.listenerId());
                }
            }
            delegate.onPartitionsAssigned(consumer, partitions);
        }

        @Override
        public void onPartitionsRevokedBeforeCommit(Consumer<?, ?> consumer, Collection<TopicPartition> partitions) {
            delegate.onPartitionsRevokedBeforeCommit(consumer, partitions);
        }

        @Override
        public void onPartitionsRevokedAfterCommit(Consumer<?, ?> consumer, Collection<TopicPartition> partitions) {
            delegate.onPartitionsRevokedAfterCommit(consumer, partitions);
        }

        @Override
        public void onPartitionsLost(Consumer<?, ?> consumer, Collection<TopicPartition> partitions) {
            delegate.onPartitionsLost(consumer, partitions);
        }

        private static ConsumerAwareRebalanceListener asConsumerAware(ConsumerRebalanceListener listener) {
            if (listener instanceof ConsumerAwareRebalanceListener aware) {
                return aware;
            }
            if (listener == null) {
                return new ConsumerAwareRebalanceListener() {};
            }
            return new ConsumerAwareRebalanceListener() {
                @Override
                public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
                    listener.onPartitionsRevoked(partitions);
                }

                @Override
                public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
                    listener.onPartitionsAssigned(partitions);
                }

                @Override
                public void onPartitionsLost(Collection<TopicPartition> partitions) {
                    listener.onPartitionsLost(partitions);
                }
            };
        }
    }
}
