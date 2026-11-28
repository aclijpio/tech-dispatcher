package com.techdispatcher.mcp.tools;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.clients.admin.Admin;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.ai.tool.annotation.Tool;
import org.springframework.ai.tool.annotation.ToolParam;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;

/**
 * MCP-инструменты управления tech-dispatcher.
 * Работает на хосте: HTTP/Keycloak через опубликованные порты, БД через 5433/5435, Kafka через 29092.
 * Токен Keycloak получается сам (client credentials, dispatcher-cli) и кэшируется до истечения.
 */
@Component
public class DispatchTools {

    private static final Logger log = LoggerFactory.getLogger(DispatchTools.class);

    private final JdbcTemplate fleetDb;
    private final JdbcTemplate dispatchDb;
    private final HttpClient http = HttpClient.newHttpClient();
    private final ObjectMapper mapper = new ObjectMapper();

    @Value("${keycloak.token-url}")
    private String tokenUrl;
    @Value("${keycloak.client-id}")
    private String clientId;
    @Value("${keycloak.client-secret}")
    private String clientSecret;
    @Value("${order.api.url}")
    private String orderApiUrl;
    @Value("${kafka.bootstrap}")
    private String kafkaBootstrap;

    private volatile String cachedToken;
    private volatile long tokenExpiresAtMs;

    public DispatchTools(@Qualifier("fleetJdbc") JdbcTemplate fleetDb,
                         @Qualifier("dispatchJdbc") JdbcTemplate dispatchDb) {
        this.fleetDb = fleetDb;
        this.dispatchDb = dispatchDb;
    }

    // ---------- Заявки (order-service) ----------

    @Tool(name = "create_order",
          description = "Создать заявку в системе tech-dispatcher. Сага автоматически назначит свободную машину.")
    public String createOrder(
            @ToolParam(description = "Описание заявки, например 'Доставка запчастей на базу'") String description) {
        try {
            ObjectNode body = mapper.createObjectNode().put("description", description);
            HttpRequest request = HttpRequest.newBuilder(URI.create(orderApiUrl + "/api/orders"))
                    .header("Content-Type", "application/json")
                    .header("Authorization", "Bearer " + token())
                    .POST(HttpRequest.BodyPublishers.ofString(mapper.writeValueAsString(body)))
                    .build();
            HttpResponse<String> resp = http.send(request, HttpResponse.BodyHandlers.ofString());
            return "HTTP " + resp.statusCode() + ": " + resp.body();
        } catch (Exception e) {
            return "Ошибка: " + e.getMessage();
        }
    }

    @Tool(name = "list_orders",
          description = "Список всех заявок с их статусами (CREATED/DISPATCHED/FAILED) и назначенными машинами.")
    public String listOrders() {
        try {
            HttpRequest request = HttpRequest.newBuilder(URI.create(orderApiUrl + "/api/orders"))
                    .header("Authorization", "Bearer " + token())
                    .GET().build();
            HttpResponse<String> resp = http.send(request, HttpResponse.BodyHandlers.ofString());
            return "HTTP " + resp.statusCode() + ": " + resp.body();
        } catch (Exception e) {
            return "Ошибка: " + e.getMessage();
        }
    }

    // ---------- Состояние системы (БД сервисов) ----------

    @Tool(name = "get_fleet_state",
          description = "Актуальное состояние парка машин из БД fleet-service: доступность, статус, топливо, температура.")
    public String getFleetState() {
        List<Map<String, Object>> rows = fleetDb.queryForList(
                "select vehicle_id, available, status, fuel_level, temperature, updated_at "
                + "from vehicle_state order by vehicle_id");
        if (rows.isEmpty()) {
            return "Парк пуст — телеметрии ещё не было. Запусти scripts/telemetry-emulator.sh";
        }
        StringBuilder sb = new StringBuilder("| vehicle | available | status | fuel% | temp | updated |\n")
                .append("|---|---|---|---|---|---|\n");
        for (Map<String, Object> row : rows) {
            sb.append("| ").append(row.get("vehicle_id"))
              .append(" | ").append(row.get("available"))
              .append(" | ").append(row.get("status"))
              .append(" | ").append(row.get("fuel_level"))
              .append(" | ").append(row.get("temperature"))
              .append(" | ").append(row.get("updated_at")).append(" |\n");
        }
        return sb.toString();
    }

    @Tool(name = "get_saga_states",
          description = "Последние саги назначения из БД dispatch-saga: состояние (RESERVING/COMPLETED/COMPENSATED/FAILED_NO_VEHICLE), машина, время.")
    public String getSagaStates() {
        List<Map<String, Object>> rows = dispatchDb.queryForList(
                "select order_id, vehicle_id, state, created_at, updated_at "
                + "from saga order by updated_at desc limit 20");
        if (rows.isEmpty()) {
            return "Саг пока нет — заявок ещё не создавалось.";
        }
        StringBuilder sb = new StringBuilder("| order | vehicle | state | created | updated |\n")
                .append("|---|---|---|---|---|\n");
        for (Map<String, Object> row : rows) {
            sb.append("| ").append(String.valueOf(row.get("order_id")).substring(0, 8))
              .append(" | ").append(row.get("vehicle_id"))
              .append(" | ").append(row.get("state"))
              .append(" | ").append(row.get("created_at"))
              .append(" | ").append(row.get("updated_at")).append(" |\n");
        }
        return sb.toString();
    }

    // ---------- Kafka ----------

    @Tool(name = "list_kafka_topics",
          description = "Список топиков Kafka: число партиций и реплик. Внутренние топики помечены.")
    public String listKafkaTopics() {
        try (Admin admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaBootstrap))) {
            Set<String> names = admin.listTopics().names().get(15, java.util.concurrent.TimeUnit.SECONDS);
            var described = admin.describeTopics(names).allTopicNames().get(15, java.util.concurrent.TimeUnit.SECONDS);
            StringBuilder sb = new StringBuilder("| topic | partitions | replicas |\n|---|---|---|\n");
            described.entrySet().stream().sorted(Map.Entry.comparingByKey()).forEach(e ->
                    sb.append("| ").append(e.getKey())
                      .append(" | ").append(e.getValue().partitions().size())
                      .append(" | ").append(e.getValue().partitions().get(0).replicas().size()).append(" |\n"));
            return sb.toString();
        } catch (Exception e) {
            return "Ошибка: " + e.getMessage();
        }
    }

    @Tool(name = "read_dlq",
          description = "Прочитать сообщения из dead-letter-топиков (*.DLT): payload и заголовки с описанием ошибки обработки.")
    public String readDlq(
            @ToolParam(description = "Имя конкретного DLT-топика (например 'fleet.status-changed.DLT') или пусто для всех") String topic,
            @ToolParam(description = "Максимум сообщений на топик") int maxPerTopic) {
        int limit = Math.max(1, Math.min(maxPerTopic, 50));
        try (Admin admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaBootstrap))) {
            Set<String> all = admin.listTopics().names().get(15, java.util.concurrent.TimeUnit.SECONDS);
            List<String> dltTopics = all.stream()
                    .filter(t -> t.endsWith(".DLT"))
                    .filter(t -> topic == null || topic.isBlank() || t.equals(topic))
                    .sorted()
                    .collect(Collectors.toList());
            if (dltTopics.isEmpty()) {
                return "DLT-топики не найдены (или не совпали с '" + topic + "'). DLQ пуст — так и должно быть в здоровой системе.";
            }
            StringBuilder sb = new StringBuilder();
            for (String t : dltTopics) {
                sb.append("### ").append(t).append("\n");
                sb.append(readMessages(t, limit));
            }
            return sb.toString();
        } catch (Exception e) {
            return "Ошибка: " + e.getMessage();
        }
    }

    private String readMessages(String topic, int limit) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaBootstrap);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "mcp-dlt-reader-" + UUID.randomUUID());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, limit);

        StringBuilder sb = new StringBuilder();
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(topic));
            int total = 0;
            long deadline = System.currentTimeMillis() + 5000;
            while (total < limit && System.currentTimeMillis() < deadline) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
                for (var record : records) {
                    total++;
                    sb.append("- key=`").append(record.key())
                      .append("`, value=`").append(abbreviate(record.value(), 300)).append("`");
                    StringBuilder errBuilder = new StringBuilder();
                    for (var h : record.headers()) {
                        if (h.key().startsWith("kafka_dlt-exception")) {
                            if (errBuilder.length() > 0) {
                                errBuilder.append("; ");
                            }
                            errBuilder.append(h.key()).append("=").append(new String(h.value()));
                        }
                    }
                    String err = errBuilder.toString();
                    if (!err.isEmpty()) {
                        sb.append(", ошибка: ").append(abbreviate(err, 200));
                    }
                    sb.append("\n");
                }
            }
            if (total == 0) {
                sb.append("_пусто_\n");
            }
        }
        return sb.toString();
    }

    // ---------- Токен Keycloak ----------

    private synchronized String token() throws Exception {
        if (cachedToken != null && System.currentTimeMillis() < tokenExpiresAtMs) {
            return cachedToken;
        }
        String form = "grant_type=client_credentials&client_id=" + clientId + "&client_secret=" + clientSecret;
        HttpRequest request = HttpRequest.newBuilder(URI.create(tokenUrl))
                .header("Content-Type", "application/x-www-form-urlencoded")
                .POST(HttpRequest.BodyPublishers.ofString(form))
                .build();
        HttpResponse<String> resp = http.send(request, HttpResponse.BodyHandlers.ofString());
        var node = mapper.readTree(resp.body());
        cachedToken = node.path("access_token").asText(null);
        if (cachedToken == null) {
            throw new IllegalStateException("Keycloak не выдал токен: " + resp.body());
        }
        long expiresIn = node.path("expires_in").asLong(300);
        tokenExpiresAtMs = System.currentTimeMillis() + (expiresIn - 30) * 1000;
        log.info("Получен токен для {} (живёт {} c)", clientId, expiresIn);
        return cachedToken;
    }

    private static String abbreviate(String s, int max) {
        String oneLine = s.replace("\n", " ");
        return oneLine.length() <= max ? oneLine : oneLine.substring(0, max) + "…";
    }
}
