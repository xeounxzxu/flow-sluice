package io.github.xeounxzxu.flowsluice.jdbc;

import io.github.xeounxzxu.flowsluice.ConsumptionPolicy;
import io.github.xeounxzxu.flowsluice.ConsumptionTarget;
import io.github.xeounxzxu.flowsluice.DesiredState;
import io.github.xeounxzxu.flowsluice.PolicyStore;
import io.github.xeounxzxu.flowsluice.PolicyStoreException;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.Clock;
import java.util.Calendar;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TimeZone;
import java.util.regex.Pattern;
import javax.sql.DataSource;
import org.jspecify.annotations.Nullable;

/**
 * A {@link PolicyStore} over one table, written with plain JDBC so it runs on any database that
 * speaks standard SQL (PostgreSQL, MySQL, H2, and others).
 *
 * <p>Operators may also change the table by hand. {@code desired_state} accepts {@code RUNNING} or
 * {@code PAUSED} in any letter case. A row with any other value makes the whole read fail, and the
 * reconciler then keeps the last known state rather than guessing.
 */
public final class JdbcPolicyStore implements PolicyStore {

    public static final String DEFAULT_TABLE = "flowsluice_policy";

    private static final Pattern IDENTIFIER = Pattern.compile("[A-Za-z_][A-Za-z0-9_]*(\\.[A-Za-z_][A-Za-z0-9_]*)?");
    private static final String SCHEMA_RESOURCE = "schema.sql";

    private final DataSource dataSource;
    private final String table;
    private final Clock clock;

    public JdbcPolicyStore(DataSource dataSource) {
        this(dataSource, DEFAULT_TABLE, Clock.systemUTC());
    }

    public JdbcPolicyStore(DataSource dataSource, String table, Clock clock) {
        if (!IDENTIFIER.matcher(table).matches()) {
            throw new IllegalArgumentException("Invalid table name: " + table);
        }
        this.dataSource = dataSource;
        this.table = table;
        this.clock = clock;
    }

    /** Creates the policy table when it does not exist yet. Safe to call on every startup. */
    public void initializeSchema() {
        String ddl = schemaSql().replace("${table}", table);
        try (Connection connection = dataSource.getConnection();
                Statement statement = connection.createStatement()) {
            statement.execute(ddl);
        } catch (SQLException e) {
            throw new PolicyStoreException("Could not create table " + table, e);
        }
    }

    @Override
    public Map<ConsumptionTarget, ConsumptionPolicy> findAll(Collection<ConsumptionTarget> targets) {
        Map<ConsumptionTarget, ConsumptionPolicy> found = new HashMap<>();
        if (targets.isEmpty()) {
            return found;
        }
        Set<String> groups = new HashSet<>();
        targets.forEach(target -> groups.add(target.group()));
        String sql = "SELECT consumer_group, destination, desired_state, version, updated_at, updated_by, reason FROM "
                + table + " WHERE consumer_group IN (" + placeholders(groups.size()) + ")";
        try (Connection connection = dataSource.getConnection();
                PreparedStatement statement = connection.prepareStatement(sql)) {
            int index = 1;
            for (String group : groups) {
                statement.setString(index++, group);
            }
            try (ResultSet rows = statement.executeQuery()) {
                while (rows.next()) {
                    ConsumptionPolicy policy = toPolicy(rows);
                    if (targets.contains(policy.target())) {
                        found.put(policy.target(), policy);
                    }
                }
            }
        } catch (SQLException e) {
            throw new PolicyStoreException("Could not read policies from " + table, e);
        }
        return found;
    }

    @Override
    public ConsumptionPolicy save(ConsumptionTarget target, DesiredState desiredState, @Nullable String updatedBy, @Nullable String reason) {
        Timestamp now = Timestamp.from(clock.instant());
        try (Connection connection = dataSource.getConnection()) {
            if (update(connection, target, desiredState, now, updatedBy, reason) == 0) {
                try {
                    insert(connection, target, desiredState, now, updatedBy, reason);
                } catch (SQLException e) {
                    if (!isDuplicateKey(e)) {
                        throw e;
                    }
                    // Another writer inserted the row between our UPDATE and INSERT.
                    update(connection, target, desiredState, now, updatedBy, reason);
                }
            }
            return select(connection, target);
        } catch (SQLException e) {
            throw new PolicyStoreException("Could not save policy for " + target, e);
        }
    }

    private int update(Connection connection, ConsumptionTarget target, DesiredState state, Timestamp now,
            @Nullable String updatedBy, @Nullable String reason) throws SQLException {
        String sql = "UPDATE " + table + " SET desired_state = ?, version = version + 1, updated_at = ?,"
                + " updated_by = ?, reason = ? WHERE consumer_group = ? AND destination = ?";
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, state.name());
            statement.setTimestamp(2, now, utc());
            statement.setString(3, updatedBy);
            statement.setString(4, reason);
            statement.setString(5, target.group());
            statement.setString(6, target.destination());
            return statement.executeUpdate();
        }
    }

    private void insert(Connection connection, ConsumptionTarget target, DesiredState state, Timestamp now,
            @Nullable String updatedBy, @Nullable String reason) throws SQLException {
        String sql = "INSERT INTO " + table + " (consumer_group, destination, desired_state, version, updated_at,"
                + " updated_by, reason) VALUES (?, ?, ?, 1, ?, ?, ?)";
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, target.group());
            statement.setString(2, target.destination());
            statement.setString(3, state.name());
            statement.setTimestamp(4, now, utc());
            statement.setString(5, updatedBy);
            statement.setString(6, reason);
            statement.executeUpdate();
        }
    }

    private ConsumptionPolicy select(Connection connection, ConsumptionTarget target) throws SQLException {
        String sql = "SELECT consumer_group, destination, desired_state, version, updated_at, updated_by, reason FROM "
                + table + " WHERE consumer_group = ? AND destination = ?";
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, target.group());
            statement.setString(2, target.destination());
            try (ResultSet rows = statement.executeQuery()) {
                if (!rows.next()) {
                    throw new SQLException("Row for " + target + " vanished after write");
                }
                return toPolicy(rows);
            }
        }
    }

    private ConsumptionPolicy toPolicy(ResultSet rows) throws SQLException {
        ConsumptionTarget target = ConsumptionTarget.of(rows.getString("consumer_group"), rows.getString("destination"));
        String rawState = rows.getString("desired_state");
        DesiredState state;
        try {
            state = DesiredState.valueOf(rawState.trim().toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException e) {
            throw new SQLException("Unknown desired_state '" + rawState + "' for " + target, e);
        }
        return new ConsumptionPolicy(
                target,
                state,
                rows.getLong("version"),
                rows.getTimestamp("updated_at", utc()).toInstant(),
                rows.getString("updated_by"),
                rows.getString("reason"));
    }

    // Calendar is mutable and drivers may write to it, so each call gets its own.
    private static Calendar utc() {
        return Calendar.getInstance(TimeZone.getTimeZone("UTC"));
    }

    private static boolean isDuplicateKey(SQLException e) {
        String state = e.getSQLState();
        return state != null && state.startsWith("23");
    }

    private static String placeholders(int count) {
        return String.join(", ", Collections.nCopies(count, "?"));
    }

    private static String schemaSql() {
        try (InputStream in = JdbcPolicyStore.class.getResourceAsStream(SCHEMA_RESOURCE)) {
            if (in == null) {
                throw new IllegalStateException("Missing " + SCHEMA_RESOURCE + " on the classpath");
            }
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new IllegalStateException("Could not read " + SCHEMA_RESOURCE, e);
        }
    }
}
