package io.github.xeounxzxu.flowsluice.autoconfigure;

import io.github.xeounxzxu.flowsluice.FlowSluice;
import io.github.xeounxzxu.flowsluice.InMemoryPolicyStore;
import io.github.xeounxzxu.flowsluice.PolicyStore;
import io.github.xeounxzxu.flowsluice.jdbc.JdbcPolicyStore;
import io.github.xeounxzxu.flowsluice.kafka.KafkaBinding;
import io.github.xeounxzxu.flowsluice.kafka.KafkaConsumerAdapter;
import java.time.Clock;
import java.util.List;
import javax.sql.DataSource;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.SmartLifecycle;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.config.KafkaListenerConfigUtils;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.listener.AbstractMessageListenerContainer;

// Class names, not class literals: Spring Boot 4 moved these auto-configurations to new packages,
// and a missing name in afterName is ignored. Without the ordering, the registry condition below is
// evaluated too early and FlowSluice silently stays off.
@AutoConfiguration(afterName = {
    "org.springframework.boot.autoconfigure.kafka.KafkaAutoConfiguration", // Boot 3
    "org.springframework.boot.kafka.autoconfigure.KafkaAutoConfiguration", // Boot 4
    "org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration", // Boot 3
    "org.springframework.boot.jdbc.autoconfigure.DataSourceAutoConfiguration", // Boot 4
})
@ConditionalOnClass(KafkaListenerEndpointRegistry.class)
@ConditionalOnProperty(prefix = "flowsluice", name = "enabled", matchIfMissing = true)
@ConditionalOnBean(name = KafkaListenerConfigUtils.KAFKA_LISTENER_ENDPOINT_REGISTRY_BEAN_NAME)
@EnableConfigurationProperties(FlowSluiceProperties.class)
public class FlowSluiceAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean
    PolicyStore flowSluicePolicyStore(FlowSluiceProperties properties, ObjectProvider<DataSource> dataSource) {
        if (properties.getStore() == FlowSluiceProperties.StoreType.MEMORY) {
            return new InMemoryPolicyStore();
        }
        DataSource source = dataSource.getIfUnique(() -> {
            throw new IllegalStateException("flowsluice.store=jdbc needs exactly one DataSource bean."
                    + " Add one, define your own PolicyStore bean, or set flowsluice.store=memory for local runs.");
        });
        JdbcPolicyStore store = new JdbcPolicyStore(source, properties.getJdbc().getTable(), Clock.systemUTC());
        if (properties.getJdbc().isInitializeSchema()) {
            store.initializeSchema();
        }
        return store;
    }

    @Bean
    @ConditionalOnMissingBean
    KafkaConsumerAdapter flowSluiceKafkaAdapter(
            FlowSluiceProperties properties, KafkaListenerEndpointRegistry registry, ObjectProvider<KafkaAdmin> admin) {
        List<KafkaBinding> bindings = properties.getKafka().getBindings().stream()
                .map(FlowSluiceAutoConfiguration::toBinding)
                .toList();
        return new KafkaConsumerAdapter(registry, admin.getIfAvailable(), bindings);
    }

    @Bean(destroyMethod = "close")
    @ConditionalOnMissingBean
    FlowSluice flowSluice(FlowSluiceProperties properties, PolicyStore store, KafkaConsumerAdapter adapter) {
        return new FlowSluice(store, List.of(adapter), properties.getDefaultState(), properties.getPollInterval());
    }

    @Bean
    SmartLifecycle flowSluiceLifecycle(FlowSluice flowSluice, KafkaConsumerAdapter adapter) {
        return new FlowSluiceLifecycle(flowSluice, adapter);
    }

    private static KafkaBinding toBinding(FlowSluiceProperties.Binding binding) {
        if (binding.getListenerId() == null || binding.getListenerId().isBlank()) {
            throw new IllegalStateException("Every flowsluice.kafka.bindings entry needs a listener-id");
        }
        if (binding.getGroupId() == null || binding.getGroupId().isBlank()) {
            throw new IllegalStateException("flowsluice.kafka.bindings entry '" + binding.getListenerId()
                    + "' needs a group-id");
        }
        return new KafkaBinding(binding.getListenerId(), binding.getGroupId(), binding.getDestinations());
    }

    /**
     * Starts FlowSluice one phase before the Kafka listener containers, so the rebalance guard is in
     * place and the stored decisions are loaded before the first partition is assigned.
     */
    static final class FlowSluiceLifecycle implements SmartLifecycle {

        private final FlowSluice flowSluice;
        private final KafkaConsumerAdapter adapter;
        private volatile boolean running;

        FlowSluiceLifecycle(FlowSluice flowSluice, KafkaConsumerAdapter adapter) {
            this.flowSluice = flowSluice;
            this.adapter = adapter;
        }

        @Override
        public void start() {
            adapter.install();
            flowSluice.start();
            running = true;
        }

        @Override
        public void stop() {
            flowSluice.stop();
            running = false;
        }

        @Override
        public boolean isRunning() {
            return running;
        }

        @Override
        public int getPhase() {
            return AbstractMessageListenerContainer.DEFAULT_PHASE - 100;
        }
    }
}
