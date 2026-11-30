package com.avinash.taskqueue.service;

import com.avinash.taskqueue.model.Task;
import com.avinash.taskqueue.model.TaskStatus;
import com.fasterxml.jackson.annotation.JsonFormat;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.UncheckedIOException;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.IntStream;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.Cursor;
import org.springframework.data.redis.core.ScanOptions;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.stereotype.Component;

@Component
class RedisTaskStore {
    static final String PREFIX = "task-queue:{v2}:";
    private static final String TASKS = PREFIX + "tasks";
    private static final String MIGRATED = PREFIX + "legacy-imported";
    private static final List<String> KEYS = keys();
    private static final RedisScript<List> SCRIPT =
            RedisScript.of(new ClassPathResource("redis/task-queue.lua"), List.class);

    private final StringRedisTemplate redis;
    private final ObjectMapper mapper;
    private final Clock testClock;

    @Autowired
    RedisTaskStore(StringRedisTemplate redis, ObjectMapper mapper) {
        this(redis, mapper, null);
    }

    RedisTaskStore(StringRedisTemplate redis, ObjectMapper mapper, Clock testClock) {
        this.redis = redis;
        this.mapper = mapper;
        this.testClock = testClock;
    }

    private static List<String> keys() {
        List<String> keys = new ArrayList<>(List.of(TASKS, PREFIX + "processing", PREFIX + "dead-letter",
                PREFIX + "sequence"));
        IntStream.range(0, 10).forEach(priority -> keys.add(PREFIX + "ready:" + priority));
        return List.copyOf(keys);
    }

    List<String> run(String operation, String... arguments) {
        return execute(KEYS, operation, arguments);
    }

    List<String> enqueue(StoredTask task, String keyDigest, String fingerprint, long retentionMs) {
        if (keyDigest == null) return run("enqueue", encode(task));
        List<String> keys = new ArrayList<>(KEYS);
        keys.add(PREFIX + "submission:" + keyDigest);
        return execute(keys, "enqueue", encode(task), fingerprint, Long.toString(retentionMs));
    }

    private List<String> execute(List<String> keys, String operation, String... arguments) {
        List<String> input = new ArrayList<>(List.of(operation,
                testClock == null ? "" : Long.toString(testClock.millis())));
        input.addAll(List.of(arguments));
        List<?> result = redis.execute(SCRIPT, keys, input.toArray());
        if (result == null) throw new IllegalStateException("Redis did not return a queue result");
        return result.stream().map(String.class::cast).toList();
    }

    Optional<Task> find(String id) {
        String raw = redis.<String, String>opsForHash().get(TASKS, id);
        return Optional.ofNullable(raw).map(this::readTask);
    }

    Task readTask(String raw) {
        StoredTask stored = decode(raw, StoredTask.class);
        List<Task.DeadLetterEvent> history = stored.deadLetterHistory() == null ? List.of()
                : stored.deadLetterHistory().stream().map(event -> new Task.DeadLetterEvent(
                        Instant.ofEpochMilli(event.at()), event.attempts(), event.reason())).toList();
        try {
            return new Task(stored.id(), stored.type(), mapper.readTree(stored.payload()), stored.priority(),
                    stored.status(), stored.attempts(), Instant.ofEpochMilli(stored.availableAt()),
                    Instant.ofEpochMilli(stored.createdAt()), Instant.ofEpochMilli(stored.updatedAt()),
                    stored.workerId(), stored.lastError(), stored.leaseExpiresAt() == null ? null
                            : Instant.ofEpochMilli(stored.leaseExpiresAt()), history);
        } catch (JsonProcessingException exception) {
            throw new UncheckedIOException("Unable to deserialize task payload", exception);
        }
    }

    void importLegacyTasks() {
        if (Boolean.TRUE.equals(redis.hasKey(MIGRATED))) return;
        try (Cursor<Map.Entry<String, String>> cursor = redis.<String, String>opsForHash()
                .scan("task-queue:tasks", ScanOptions.scanOptions().count(100).build())) {
            while (cursor.hasNext()) {
                Task task = decode(cursor.next().getValue(), Task.class);
                StoredTask stored = new StoredTask(task.id(), task.type(), encode(task.payload()), task.priority(),
                        task.status(), task.attempts(), task.availableAt().toEpochMilli(),
                        task.createdAt().toEpochMilli(), task.updatedAt().toEpochMilli(), null,
                        task.lastError(), null, null);
                run("import", encode(stored));
            }
        }
        redis.opsForValue().set(MIGRATED, "1");
    }

    private String encode(Object value) {
        try {
            return mapper.writeValueAsString(value);
        } catch (JsonProcessingException exception) {
            throw new UncheckedIOException("Unable to serialize task", exception);
        }
    }

    private <T> T decode(String raw, Class<T> type) {
        try {
            return mapper.readValue(raw, type);
        } catch (JsonProcessingException exception) {
            throw new UncheckedIOException("Unable to deserialize task", exception);
        }
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    @JsonInclude(JsonInclude.Include.NON_NULL)
    record StoredTask(String id, String type, String payload, int priority, TaskStatus status, int attempts,
            @JsonFormat(shape = JsonFormat.Shape.STRING) Long availableAt,
            Long createdAt, Long updatedAt, String workerId, String lastError,
            Long leaseExpiresAt, List<StoredEvent> deadLetterHistory) {
    }

    record StoredEvent(long at, int attempts, String reason) {
    }
}
