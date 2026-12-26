package io.github.xeounxzxu.flowsluice.autoconfigure;

import io.github.xeounxzxu.flowsluice.DesiredState;
import io.github.xeounxzxu.flowsluice.jdbc.JdbcPolicyStore;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.jspecify.annotations.Nullable;

/** Settings under {@code flowsluice.*}. */
@ConfigurationProperties("flowsluice")
public class FlowSluiceProperties {

    /** Whether FlowSluice controls any listener. */
    private boolean enabled = true;

    /** Where pause decisions are stored. */
    private StoreType store = StoreType.JDBC;

    /** How often each instance re-reads the store. This bounds how long a pause takes to spread. */
    private Duration pollInterval = Duration.ofSeconds(1);

    /** State of a target that has no stored decision, and of every target when the store is down at startup. */
    private DesiredState defaultState = DesiredState.RUNNING;

    private final Jdbc jdbc = new Jdbc();
    private final Kafka kafka = new Kafka();

    public enum StoreType {
        /** A table reached through the application's DataSource. Shared by every instance. */
        JDBC,
        /** A map in this JVM. For tests and local runs only. */
        MEMORY
    }

    public static class Jdbc {

        /** Name of the policy table. */
        private String table = JdbcPolicyStore.DEFAULT_TABLE;

        /** Whether to create the policy table on startup when it is missing. */
        private boolean initializeSchema = true;

        public String getTable() {
            return table;
        }

        public void setTable(String table) {
            this.table = table;
        }

        public boolean isInitializeSchema() {
            return initializeSchema;
        }

        public void setInitializeSchema(boolean initializeSchema) {
            this.initializeSchema = initializeSchema;
        }
    }

    public static class Kafka {

        /** Listener containers to control. */
        private List<Binding> bindings = new ArrayList<>();

        public List<Binding> getBindings() {
            return bindings;
        }

        public void setBindings(List<Binding> bindings) {
            this.bindings = bindings;
        }
    }

    public static class Binding {

        /** The id of the @KafkaListener. */
        private @Nullable String listenerId;

        /** The consumer group of that listener. Stored with every decision. */
        private @Nullable String groupId;

        /** Topics of that listener that can be paused one by one. */
        private Set<String> destinations = new LinkedHashSet<>();

        public @Nullable String getListenerId() {
            return listenerId;
        }

        public void setListenerId(@Nullable String listenerId) {
            this.listenerId = listenerId;
        }

        public @Nullable String getGroupId() {
            return groupId;
        }

        public void setGroupId(@Nullable String groupId) {
            this.groupId = groupId;
        }

        public Set<String> getDestinations() {
            return destinations;
        }

        public void setDestinations(Set<String> destinations) {
            this.destinations = destinations;
        }
    }

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public StoreType getStore() {
        return store;
    }

    public void setStore(StoreType store) {
        this.store = store;
    }

    public Duration getPollInterval() {
        return pollInterval;
    }

    public void setPollInterval(Duration pollInterval) {
        this.pollInterval = pollInterval;
    }

    public DesiredState getDefaultState() {
        return defaultState;
    }

    public void setDefaultState(DesiredState defaultState) {
        this.defaultState = defaultState;
    }

    public Jdbc getJdbc() {
        return jdbc;
    }

    public Kafka getKafka() {
        return kafka;
    }
}
