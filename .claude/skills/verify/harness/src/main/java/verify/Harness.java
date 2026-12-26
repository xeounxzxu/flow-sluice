package verify;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.github.xeounxzxu.flowsluice.ConsumptionTarget;
import io.github.xeounxzxu.flowsluice.FlowSluice;
import io.github.xeounxzxu.flowsluice.ObservedState;
import io.github.xeounxzxu.flowsluice.TargetStatus;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.Statement;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;

/**
 * Host app that uses FlowSluice the way a user would: the starter, a DataSource, and a plain
 * {@code @KafkaListener}. Modes:
 *
 * <pre>
 *   broker  start an embedded KRaft broker and an H2 TCP server; stays up until killed
 *   app     start the Spring Boot app with the listener and an HTTP control port
 *   produce TOPIC PREFIX COUNT   send COUNT records with values PREFIX0..PREFIX{COUNT-1}
 *   sql     STATEMENT            run one SQL statement against the policy database
 * </pre>
 *
 * Ports and paths come from environment variables set by verify.sh.
 */
@SpringBootApplication
public class Harness {

    static final String GROUP = "orders-group";
    static final String[] TOPICS = {"orders-a", "orders-b"};

    static String env(String name) {
        String value = System.getenv(name);
        if (value == null) {
            throw new IllegalStateException("Missing env " + name + "; run through verify.sh");
        }
        return value;
    }

    /** The embedded KRaft broker picks its own port; broker mode writes it here. */
    static Path bootstrapFile() {
        return Path.of(env("VERIFY_STATE"), "bootstrap");
    }

    static String bootstrap() throws IOException {
        return Files.readString(bootstrapFile()).trim();
    }

    static String jdbcUrl() {
        return "jdbc:h2:tcp://localhost:" + env("VERIFY_H2_PORT") + "/policy";
    }

    public static void main(String[] args) throws Exception {
        switch (args.length == 0 ? "" : args[0]) {
            case "broker" -> broker();
            case "app" -> app();
            case "produce" -> {
                quietLogs();
                produce(args[1], args[2], Integer.parseInt(args[3]));
            }
            case "sql" -> {
                quietLogs();
                sql(args[1]);
            }
            default -> throw new IllegalArgumentException("Usage: broker | app | produce TOPIC PREFIX COUNT | sql STATEMENT");
        }
    }

    /** One-shot CLI modes print only their result. */
    static void quietLogs() {
        ((ch.qos.logback.classic.Logger) org.slf4j.LoggerFactory.getLogger(org.slf4j.Logger.ROOT_LOGGER_NAME))
                .setLevel(ch.qos.logback.classic.Level.WARN);
    }

    static void broker() throws Exception {
        org.h2.tools.Server.createTcpServer(
                        "-tcpPort", env("VERIFY_H2_PORT"), "-baseDir", env("VERIFY_STATE") + "/h2", "-ifNotExists")
                .start();
        EmbeddedKafkaKraftBroker kafka = new EmbeddedKafkaKraftBroker(1, 3, TOPICS);
        kafka.afterPropertiesSet();
        Files.writeString(bootstrapFile(), kafka.getBrokersAsString());
        System.out.println("VERIFY BROKER READY kafka=" + kafka.getBrokersAsString() + " h2=" + jdbcUrl());
        Thread.currentThread().join();
    }

    static void app() throws IOException {
        SpringApplication app = new SpringApplication(Harness.class);
        Map<String, Object> props = new HashMap<>();
        props.put("spring.main.banner-mode", "off");
        props.put("spring.kafka.bootstrap-servers", bootstrap());
        props.put("spring.kafka.consumer.auto-offset-reset", "earliest");
        props.put("spring.datasource.url", jdbcUrl());
        props.put("flowsluice.poll-interval", "1s");
        props.put("flowsluice.kafka.bindings[0].listener-id", "orders");
        props.put("flowsluice.kafka.bindings[0].group-id", GROUP);
        props.put("flowsluice.kafka.bindings[0].destinations", String.join(",", TOPICS));
        app.setDefaultProperties(props);
        ConfigurableApplicationContext context = app.run();
        FlowSluice sluice = context.getBean(FlowSluice.class);
        control(sluice);
        System.out.println("VERIFY APP READY http=localhost:" + env("VERIFY_HTTP_PORT"));
    }

    /** HTTP control port. It calls the same FlowSluice bean a user's own code would inject. */
    static void control(FlowSluice sluice) throws IOException {
        HttpServer http = HttpServer.create(new InetSocketAddress("127.0.0.1", Integer.parseInt(env("VERIFY_HTTP_PORT"))), 0);
        http.createContext("/status", exchange -> {
            StringBuilder body = new StringBuilder();
            for (TargetStatus status : sluice.status()) {
                body.append(status.target()).append('\t').append(status.desired()).append('\t').append(status.observed())
                        .append('\t').append(status.policy().map(p -> "v" + p.version() + " by=" + p.updatedBy()).orElse("-"))
                        .append('\n');
            }
            reply(exchange, 200, body.toString());
        });
        http.createContext("/ready", exchange -> {
            boolean ready = sluice.status().stream().noneMatch(s -> s.observed() == ObservedState.UNASSIGNED);
            reply(exchange, ready ? 200 : 503, ready ? "ready\n" : "partitions not assigned yet\n");
        });
        http.createContext("/pause", exchange -> change(exchange, sluice, true));
        http.createContext("/resume", exchange -> change(exchange, sluice, false));
        http.start();
    }

    static void change(HttpExchange exchange, FlowSluice sluice, boolean pause) throws IOException {
        if (!"POST".equals(exchange.getRequestMethod())) {
            reply(exchange, 405, "POST only\n");
            return;
        }
        Map<String, String> query = new HashMap<>();
        String raw = exchange.getRequestURI().getRawQuery();
        if (raw != null) {
            for (String pair : raw.split("&")) {
                String[] kv = pair.split("=", 2);
                query.put(kv[0], kv.length > 1 ? URLDecoder.decode(kv[1], StandardCharsets.UTF_8) : "");
            }
        }
        ConsumptionTarget target = ConsumptionTarget.of(GROUP, query.getOrDefault("topic", ""));
        String by = query.getOrDefault("by", "verify");
        String reason = query.get("reason");
        var policy = pause ? sluice.pause(target, by, reason) : sluice.resume(target, by, reason);
        reply(exchange, 200, policy.target() + " " + policy.desiredState() + " v" + policy.version() + "\n");
    }

    static void reply(HttpExchange exchange, int code, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.sendResponseHeaders(code, bytes.length);
        try (OutputStream out = exchange.getResponseBody()) {
            out.write(bytes);
        }
    }

    static void produce(String topic, String prefix, int count) throws Exception {
        Properties props = new Properties();
        props.put("bootstrap.servers", bootstrap());
        try (KafkaProducer<String, String> producer =
                new KafkaProducer<>(props, new StringSerializer(), new StringSerializer())) {
            for (int i = 0; i < count; i++) {
                producer.send(new ProducerRecord<>(topic, prefix + i, prefix + i)).get();
            }
        }
        System.out.println("produced " + count + " to " + topic);
    }

    static void sql(String statement) throws Exception {
        try (Connection connection = DriverManager.getConnection(jdbcUrl());
                Statement st = connection.createStatement()) {
            if (st.execute(statement)) {
                try (ResultSet rows = st.getResultSet()) {
                    ResultSetMetaData meta = rows.getMetaData();
                    while (rows.next()) {
                        StringBuilder line = new StringBuilder();
                        for (int i = 1; i <= meta.getColumnCount(); i++) {
                            line.append(i > 1 ? "\t" : "").append(rows.getString(i));
                        }
                        System.out.println(line);
                    }
                }
            } else {
                System.out.println("updated " + st.getUpdateCount());
            }
        }
    }

    @Bean
    Listener listener() {
        return new Listener();
    }

    /** A plain listener. Every delivered record is appended to consumed.log as TOPIC<TAB>VALUE. */
    static class Listener {
        private final Path log = Path.of(env("VERIFY_EVIDENCE"), "consumed.log");

        @KafkaListener(id = "orders", groupId = GROUP, topics = {"orders-a", "orders-b"}, concurrency = "3")
        void onRecord(ConsumerRecord<String, String> record) throws IOException {
            synchronized (this) {
                Files.writeString(log, record.topic() + "\t" + record.value() + "\n",
                        StandardOpenOption.CREATE, StandardOpenOption.APPEND);
            }
        }
    }
}
