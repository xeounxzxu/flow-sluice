package io.github.xeounxzxu.flowsluice.jdbc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.xeounxzxu.flowsluice.ConsumptionPolicy;
import io.github.xeounxzxu.flowsluice.ConsumptionTarget;
import io.github.xeounxzxu.flowsluice.DesiredState;
import io.github.xeounxzxu.flowsluice.PolicyStoreException;
import java.sql.Connection;
import java.sql.Statement;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import javax.sql.DataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Behavior every database must show. Subclasses supply the database. */
abstract class JdbcPolicyStoreContract {

    private static final Instant NOW = Instant.parse("2026-01-02T03:04:05Z");
    private static final ConsumptionTarget A = ConsumptionTarget.of("orders", "topic-a");
    private static final ConsumptionTarget B = ConsumptionTarget.of("orders", "topic-b");
    private static final ConsumptionTarget OTHER_GROUP_A = ConsumptionTarget.of("billing", "topic-a");

    private JdbcPolicyStore store;

    abstract DataSource dataSource();

    @BeforeEach
    void setUp() throws Exception {
        try (Connection c = dataSource().getConnection(); Statement s = c.createStatement()) {
            s.execute("DROP TABLE IF EXISTS flowsluice_policy");
        }
        store = new JdbcPolicyStore(dataSource(), JdbcPolicyStore.DEFAULT_TABLE, Clock.fixed(NOW, ZoneOffset.UTC));
        store.initializeSchema();
        store.initializeSchema();
    }

    @Test
    void firstSaveCreatesVersionOne() {
        ConsumptionPolicy saved = store.save(A, DesiredState.PAUSED, "ops", "outage");

        assertThat(saved).isEqualTo(new ConsumptionPolicy(A, DesiredState.PAUSED, 1, NOW, "ops", "outage"));
    }

    @Test
    void laterSavesReplaceStateAndBumpVersion() {
        store.save(A, DesiredState.PAUSED, "ops", "outage");
        ConsumptionPolicy saved = store.save(A, DesiredState.RUNNING, "bob", null);

        assertThat(saved.version()).isEqualTo(2);
        assertThat(saved.desiredState()).isEqualTo(DesiredState.RUNNING);
        assertThat(saved.updatedBy()).isEqualTo("bob");
        assertThat(saved.reason()).isNull();
    }

    @Test
    void findAllReturnsOnlyRequestedTargets() {
        store.save(A, DesiredState.PAUSED, "ops", null);
        store.save(OTHER_GROUP_A, DesiredState.PAUSED, "ops", null);

        Map<ConsumptionTarget, ConsumptionPolicy> found = store.findAll(List.of(A, B));

        assertThat(found).containsOnlyKeys(A);
    }

    @Test
    void handEditedRowsAreReadCaseInsensitively() throws Exception {
        store.save(A, DesiredState.RUNNING, "ops", null);
        execute("UPDATE flowsluice_policy SET desired_state = 'paused' WHERE destination = 'topic-a'");

        assertThat(store.findAll(List.of(A)).get(A).desiredState()).isEqualTo(DesiredState.PAUSED);
    }

    @Test
    void unknownStateFailsTheRead() throws Exception {
        store.save(A, DesiredState.RUNNING, "ops", null);
        execute("UPDATE flowsluice_policy SET desired_state = 'STOPPED'");

        assertThatThrownBy(() -> store.findAll(List.of(A))).isInstanceOf(PolicyStoreException.class);
    }

    private void execute(String sql) throws Exception {
        try (Connection c = dataSource().getConnection(); Statement s = c.createStatement()) {
            s.execute(sql);
        }
    }
}
