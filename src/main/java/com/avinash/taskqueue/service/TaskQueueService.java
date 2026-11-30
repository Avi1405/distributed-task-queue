package com.avinash.taskqueue.service;

import com.avinash.taskqueue.api.CreateTaskRequest;
import com.avinash.taskqueue.config.TaskQueueProperties;
import com.avinash.taskqueue.model.ClaimedTask;
import com.avinash.taskqueue.model.DeadLetterPage;
import com.avinash.taskqueue.model.Task;
import com.avinash.taskqueue.model.TaskStatus;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.annotation.PostConstruct;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.DoubleSupplier;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

@Service
public class TaskQueueService {
    private static final long MAX_AVAILABLE_MILLIS = (1L << 53) - 1;
    private final RedisTaskStore store;
    private final TaskQueueProperties properties;
    private final ObjectMapper mapper;
    private final DoubleSupplier random;
    private final Counter enqueued;
    private final Counter completed;
    private final Counter failed;
    private final Counter recovered;

    @Autowired
    TaskQueueService(RedisTaskStore store, TaskQueueProperties properties, ObjectMapper mapper,
            MeterRegistry registry) {
        this(store, properties, mapper, registry, () -> ThreadLocalRandom.current().nextDouble());
    }

    TaskQueueService(RedisTaskStore store, TaskQueueProperties properties, ObjectMapper mapper,
            MeterRegistry registry, DoubleSupplier random) {
        this.store = store;
        this.properties = properties;
        this.mapper = mapper;
        this.random = random;
        enqueued = registry.counter("task.queue.enqueued");
        completed = registry.counter("task.queue.completed");
        failed = registry.counter("task.queue.failed");
        recovered = registry.counter("task.queue.recovered");
        registry.gauge("task.queue.depth", this, service -> service.stats().get("queued").doubleValue());
    }

    @PostConstruct
    void importLegacyTasks() {
        store.importLegacyTasks();
    }

    public Task enqueue(CreateTaskRequest request, String key) {
        if (key != null && (key.isBlank() || key.getBytes(StandardCharsets.UTF_8).length > 256)) {
            throw new IllegalArgumentException("Idempotency-Key must contain 1 to 256 bytes and cannot be blank");
        }
        Long availableAt = availableMillis(request);
        RedisTaskStore.StoredTask task = new RedisTaskStore.StoredTask(UUID.randomUUID().toString(), request.type(),
                request.payload().toString(), request.priority(), TaskStatus.QUEUED, 0,
                availableAt, null, null, null, null, null, null);
        List<String> result = store.enqueue(task, key == null ? null : digest(key),
                key == null ? null : fingerprint(request, availableAt), properties.idempotencyRetention().toMillis());
        if (result.get(0).equals("KEY_CONFLICT")) {
            throw new TaskConflictException("Idempotency-Key already identifies a different task submission");
        }
        if (result.get(0).equals("EXISTING")) return store.readTask(result.get(1));
        Task saved = transitionResult(task.id(), result);
        enqueued.increment();
        return saved;
    }

    public Optional<ClaimedTask> claim(String workerId) {
        String token = UUID.randomUUID().toString();
        while (true) {
            List<String> result = store.run("claim", workerId, token,
                    Long.toString(properties.leaseDuration().toMillis()));
            switch (result.get(0)) {
                case "OK" -> { return Optional.of(new ClaimedTask(store.readTask(result.get(1)), token)); }
                case "EMPTY" -> { return Optional.empty(); }
                case "MORE" -> { }
                default -> throw new IllegalStateException("Unexpected Redis claim result: " + result.get(0));
            }
        }
    }

    public Task complete(String id, String token) {
        Task task = transitionResult(id, store.run("complete", id, token));
        completed.increment();
        return task;
    }

    public Task fail(String id, String token, String reason) {
        Task task = transitionResult(id, retryTransition("fail", id, token, reason));
        failed.increment();
        return task;
    }

    public Task renew(String id, String token) {
        return transitionResult(id, store.run("renew", id, token,
                Long.toString(properties.leaseDuration().toMillis()),
                Long.toString(properties.maxLeaseDuration().toMillis())));
    }

    @Scheduled(fixedDelayString = "${task-queue.recovery-interval-ms}")
    void recoverExpired() {
        for (String id : store.run("expired", Integer.toString(properties.recoveryBatchSize()))) {
            String result = retryTransition("recover", id).get(0);
            if (result.equals("OK")) recovered.increment();
            else if (!result.equals("SKIPPED")) throw new IllegalStateException("Unexpected recovery result: " + result);
        }
    }

    public Optional<Task> find(String id) {
        return store.find(id);
    }

    public Map<String, Long> stats() {
        List<String> result = store.run("stats");
        return Map.of("queued", Long.parseLong(result.get(0)), "processing", Long.parseLong(result.get(1)),
                "deadLetter", Long.parseLong(result.get(2)));
    }

    public DeadLetterPage deadLetters(int limit, String cursor) {
        if (limit < 1 || limit > 100) throw new IllegalArgumentException("limit must be between 1 and 100");
        if (cursor != null && !cursor.matches("[0-9]{19}:[0-9a-f-]{36}")) {
            throw new IllegalArgumentException("Invalid dead-letter cursor");
        }
        List<String> result = store.run("listDeadLetter", Integer.toString(limit), cursor == null ? "" : cursor);
        return new DeadLetterPage(result.subList(1, result.size()).stream().map(store::readTask).toList(),
                result.get(0).isEmpty() ? null : result.get(0));
    }

    public Task replay(String id) {
        return transitionResult(id, store.run("replay", id));
    }

    private List<String> retryTransition(String operation, String... arguments) {
        String[] input = Arrays.copyOf(arguments, arguments.length + 5);
        input[arguments.length] = Integer.toString(properties.maxAttempts());
        input[arguments.length + 1] = Long.toString(properties.retryBaseDelay().toMillis());
        input[arguments.length + 2] = Long.toString(properties.retryMaxDelay().toMillis());
        input[arguments.length + 3] = Double.toString(properties.retryJitter());
        input[arguments.length + 4] = Double.toString(random.getAsDouble());
        return store.run(operation, input);
    }

    private Task transitionResult(String id, List<String> result) {
        return switch (result.get(0)) {
            case "OK" -> store.readTask(result.get(1));
            case "NOT_FOUND" -> throw new TaskNotFoundException(id);
            case "CONFLICT" -> throw new TaskConflictException("Task " + id + " is not eligible for this transition");
            default -> throw new IllegalStateException("Unexpected Redis queue result: " + result.get(0));
        };
    }

    private Long availableMillis(CreateTaskRequest request) {
        if (request.availableAt() == null) return null;
        try {
            long millis = request.availableAt().toEpochMilli();
            if (millis >= -MAX_AVAILABLE_MILLIS && millis <= MAX_AVAILABLE_MILLIS) return millis;
        } catch (ArithmeticException ignored) {
        }
        throw new IllegalArgumentException("availableAt is outside the supported millisecond range");
    }

    private String fingerprint(CreateTaskRequest request, Long availableAt) {
        ArrayNode input = mapper.createArrayNode().add(request.type()).add(canonical(request.payload()))
                .add(request.priority()).add(availableAt);
        return digest(input.toString());
    }

    private JsonNode canonical(JsonNode value) {
        if (value.isObject()) {
            Map<String, JsonNode> fields = new TreeMap<>();
            value.fields().forEachRemaining(field -> fields.put(field.getKey(), field.getValue()));
            ObjectNode object = mapper.createObjectNode();
            fields.forEach((name, child) -> object.set(name, canonical(child)));
            return object;
        }
        if (value.isArray()) {
            ArrayNode array = mapper.createArrayNode();
            value.forEach(child -> array.add(canonical(child)));
            return array;
        }
        return value;
    }

    private static String digest(String value) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                    .digest(value.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException exception) {
            throw new IllegalStateException(exception);
        }
    }
}
