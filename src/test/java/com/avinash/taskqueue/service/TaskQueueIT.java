package com.avinash.taskqueue.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.avinash.taskqueue.api.ApiExceptionHandler;
import com.avinash.taskqueue.api.CreateTaskRequest;
import com.avinash.taskqueue.api.TaskQueueController;
import com.avinash.taskqueue.config.TaskQueueProperties;
import com.avinash.taskqueue.model.ClaimedTask;
import com.avinash.taskqueue.model.Task;
import com.avinash.taskqueue.model.TaskStatus;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.github.dockerjava.api.model.ExposedPort;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.data.redis.connection.RedisStandaloneConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.MediaType;
import org.springframework.http.converter.json.MappingJackson2HttpMessageConverter;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.utility.DockerImageName;

class TaskQueueIT {
    private static final Instant START = Instant.parse("2026-01-01T00:00:00Z");
    private static final String PREFIX = RedisTaskStore.PREFIX;
    private static LettuceConnectionFactory connection;
    private static GenericContainer<?> container;
    private static StringRedisTemplate redis;

    private final ObjectMapper mapper = new ObjectMapper().findAndRegisterModules()
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
    private final ManualClock clock = new ManualClock();
    private TaskQueueService queue;
    private SimpleMeterRegistry registry;

    @BeforeAll
    static void connect() {
        String port = System.getenv("DTQ_TEST_REDIS_PORT");
        if (port == null) {
            container = new GenericContainer<>(DockerImageName.parse("redis:7.4-alpine"))
                    .withExposedPorts(6379).withCommand("redis-server", "--appendonly", "yes")
                    .waitingFor(Wait.forListeningPort());
            container.start();
        }
        connectToRedis(
                container == null ? "127.0.0.1" : container.getHost(),
                container == null ? Integer.parseInt(port) : container.getMappedPort(6379));
    }

    private static void connectToRedis(String host, int port) {
        if (connection != null) connection.destroy();
        RedisStandaloneConfiguration configuration = new RedisStandaloneConfiguration(host, port);
        configuration.setDatabase(15);
        connection = new LettuceConnectionFactory(configuration);
        connection.afterPropertiesSet();
        redis = new StringRedisTemplate(connection);
    }

    @AfterAll
    static void disconnect() {
        if (connection != null) connection.destroy();
        if (container != null) container.stop();
    }

    @BeforeEach
    void setup() {
        try (var client = connection.getConnection()) {
            client.serverCommands().flushDb();
        }
        registry = new SimpleMeterRegistry();
        queue = newQueue(3, 0, 30, 100);
    }

    @Test
    void ordersEligibleTasksByPriorityThenTimeThenInsertion() throws Exception {
        Task low = enqueue(1, null);
        Task high = enqueue(9, START.plusMillis(1));
        Task tied = enqueue(9, START.plusMillis(1));
        Task future = enqueue(9, START.plusSeconds(30));
        assertThat(queue.claim("worker").orElseThrow().task().id()).isEqualTo(low.id());
        assertThat(queue.claim("worker")).isEmpty();
        clock.advance(1);
        assertThat(queue.claim("worker").orElseThrow().task().id()).isEqualTo(high.id());
        assertThat(queue.claim("worker").orElseThrow().task().id()).isEqualTo(tied.id());
        assertThat(queue.claim("worker")).isEmpty();
        clock.advance(29_999);
        assertThat(queue.claim("worker").orElseThrow().task().id()).isEqualTo(future.id());

        Task olderLow = enqueue(1, null);
        clock.advance(1);
        Task laterHigh = enqueue(9, null);
        assertThat(queue.claim("worker").orElseThrow().task().id()).isEqualTo(laterHigh.id());
        assertThat(queue.claim("worker").orElseThrow().task().id()).isEqualTo(olderLow.id());
    }

    @Test
    void rejectsExpiredAndStaleTokensAndRecoversOnlyOnce() throws Exception {
        Task task = enqueue(4, null);
        ClaimedTask original = queue.claim("worker-a").orElseThrow();
        assertThat(original.task().leaseExpiresAt()).isEqualTo(START.plusSeconds(1));
        assertThat(indexSize("ready:4")).isZero();
        assertThat(indexSize("processing")).isEqualTo(1);
        clock.advance(999);
        queue.recoverExpired();
        assertThat(queue.find(task.id()).orElseThrow().status()).isEqualTo(TaskStatus.PROCESSING);
        clock.advance(1);
        assertThatThrownBy(() -> queue.complete(task.id(), original.claimToken()))
                .isInstanceOf(TaskConflictException.class);

        TaskQueueService restarted = newQueue(3, 0, 30, 100);
        race(() -> { queue.recoverExpired(); return true; }, () -> { restarted.recoverExpired(); return true; });
        assertThat(registry.get("task.queue.recovered").counter().count()).isEqualTo(1);
        assertThat(queue.stats()).containsEntry("queued", 1L).containsEntry("processing", 0L);
        assertThat(queue.claim("worker-b")).isEmpty();
        clock.advance(2_000);
        ClaimedTask replacement = restarted.claim("worker-b").orElseThrow();
        assertThat(replacement.task().id()).isEqualTo(task.id());
        assertThat(replacement.task().attempts()).isEqualTo(2);
        assertThat(replacement.claimToken()).isNotEqualTo(original.claimToken());
        assertThatThrownBy(() -> queue.fail(task.id(), original.claimToken(), "late"))
                .isInstanceOf(TaskConflictException.class);
        assertThatThrownBy(() -> queue.complete(task.id(), original.claimToken()))
                .isInstanceOf(TaskConflictException.class);
        assertThat(restarted.complete(task.id(), replacement.claimToken()).status()).isEqualTo(TaskStatus.COMPLETED);
        assertThat(queue.stats().values()).containsOnly(0L);
    }

    @Test
    void renewsBeforeExpiryWithoutPassingMaximumLeaseAge() throws Exception {
        Task task = enqueue(0, null);
        ClaimedTask claim = queue.claim("worker-a").orElseThrow();
        clock.advance(800);
        assertThat(queue.renew(task.id(), claim.claimToken()).leaseExpiresAt()).isEqualTo(START.plusMillis(1_800));
        clock.advance(800);
        assertThat(queue.renew(task.id(), claim.claimToken()).leaseExpiresAt()).isEqualTo(START.plusMillis(2_600));
        clock.advance(800);
        assertThat(queue.renew(task.id(), claim.claimToken()).leaseExpiresAt()).isEqualTo(START.plusMillis(3_000));
        clock.advance(300);
        queue.recoverExpired();
        assertThat(queue.find(task.id()).orElseThrow().status()).isEqualTo(TaskStatus.PROCESSING);
        clock.advance(300);
        assertThat(race(() -> conflictsWith(() -> queue.renew(task.id(), claim.claimToken())),
                () -> { queue.recoverExpired(); return true; })).containsExactly(true, true);
        assertThat(queue.find(task.id()).orElseThrow().status()).isEqualTo(TaskStatus.QUEUED);
    }

    @Test
    void onlyOneConcurrentAcknowledgmentCanWin() throws Exception {
        Task task = enqueue(0, null);
        ClaimedTask claim = queue.claim("worker-a").orElseThrow();
        List<Boolean> outcomes = race(() -> !conflictsWith(() -> queue.complete(task.id(), claim.claimToken())),
                () -> !conflictsWith(() -> queue.fail(task.id(), claim.claimToken(), "failed")));
        assertThat(outcomes).containsExactlyInAnyOrder(true, false);
        assertThat(indexSize("processing")).isZero();
        TaskStatus state = queue.find(task.id()).orElseThrow().status();
        assertThat(indexSize("ready:0")).isEqualTo(state == TaskStatus.QUEUED ? 1 : 0);
        assertThatThrownBy(() -> queue.complete(task.id(), claim.claimToken())).isInstanceOf(TaskConflictException.class);
    }

    @Test
    void capsExponentialRetryAndAppliesJitterToFailuresAndRecovery() throws Exception {
        queue = newQueue(5, 0.2, 3, 100);
        Task task = enqueue(4, null);
        ClaimedTask first = queue.claim("worker").orElseThrow();
        Task retry = queue.fail(task.id(), first.claimToken(), "transient");
        assertThat(retry.availableAt()).isEqualTo(START.plusMillis(1_800));
        clock.advance(1_800);
        queue.claim("worker").orElseThrow();
        clock.advance(1_000);
        queue.recoverExpired();
        Task recovered = queue.find(task.id()).orElseThrow();
        assertThat(recovered.availableAt()).isEqualTo(START.plusMillis(5_500));
        assertThat(recovered.lastError()).isEqualTo("Worker lease expired");
        clock.advance(2_700);
        ClaimedTask third = queue.claim("worker").orElseThrow();
        assertThat(queue.complete(task.id(), third.claimToken()).status()).isEqualTo(TaskStatus.COMPLETED);
    }

    @Test
    void paginatesDeadLettersAndReplaysExactlyOnceWithHistory() throws Exception {
        queue = newQueue(1, 0, 30, 1);
        Task first = enqueue(1, null);
        Task second = enqueue(1, null);
        queue.claim("worker-a").orElseThrow();
        queue.claim("worker-b").orElseThrow();
        clock.advance(1_000);
        queue.recoverExpired();
        assertThat(queue.stats()).containsEntry("processing", 1L).containsEntry("deadLetter", 1L);
        queue.recoverExpired();
        var page = queue.deadLetters(1, null);
        assertThat(page.tasks()).hasSize(1);
        assertThat(page.nextCursor()).isNotNull();
        Task dead = page.tasks().get(0);
        Task other = queue.deadLetters(1, page.nextCursor()).tasks().get(0);
        assertThat(List.of(dead.id(), other.id())).containsExactlyInAnyOrder(first.id(), second.id());
        assertThat(queue.deadLetters(1, page.nextCursor()).nextCursor()).isNull();

        assertThat(race(() -> !conflictsWith(() -> queue.replay(dead.id())),
                () -> !conflictsWith(() -> queue.replay(dead.id())))).containsExactlyInAnyOrder(true, false);
        var remaining = queue.deadLetters(1, page.nextCursor());
        assertThat(remaining.tasks()).extracting(Task::id).containsExactly(other.id());
        ClaimedTask replayed = queue.claim("worker-c").orElseThrow();
        assertThat(replayed.task().id()).isEqualTo(dead.id());
        assertThat(replayed.task().attempts()).isEqualTo(1);
        assertThat(replayed.task().deadLetterHistory()).extracting(Task.DeadLetterEvent::reason)
                .containsExactly("Worker lease expired");
        assertThat(queue.complete(dead.id(), replayed.claimToken()).deadLetterHistory()).hasSize(1);
    }

    @Test
    void deduplicatesConcurrentAndLostResponseSubmissions() throws Exception {
        CreateTaskRequest first = new CreateTaskRequest("example", mapper.readTree("{\"z\":[],\"a\":9007199254740993}"), 4, null);
        CreateTaskRequest equivalent = new CreateTaskRequest("example", mapper.readTree("{\"a\":9007199254740993,\"z\":[]}"), 4, null);
        List<String> ids = race(() -> queue.enqueue(first, "request-1").id(),
                () -> queue.enqueue(equivalent, "request-1").id());
        String id = ids.get(0);
        assertThat(ids).containsOnly(id);
        assertThat(queue.enqueue(first, "request-1").id()).isEqualTo(id);
        assertThat(queue.find(id).orElseThrow().payload()).isEqualTo(first.payload());
        assertThat(indexSize("ready:4")).isEqualTo(1);
        assertThatThrownBy(() -> queue.enqueue(new CreateTaskRequest("different", first.payload(), 4, null), "request-1"))
                .isInstanceOf(TaskConflictException.class);
        assertThat(queue.enqueue(first, null).id()).isNotEqualTo(queue.enqueue(first, null).id());
        String submission = redis.keys(PREFIX + "submission:*").iterator().next();
        assertThat(redis.getExpire(submission, TimeUnit.MILLISECONDS)).isBetween(1L, 86_400_000L);
        redis.expireAt(submission, Instant.EPOCH);
        assertThat(queue.enqueue(first, "request-1").id()).isNotEqualTo(id);
    }

    @Test
    void recoversWhenRedisCommitsButTheClientLosesTheResponse() throws Exception {
        var loseEnqueue = new AtomicBoolean(true);
        var loseClaim = new AtomicBoolean(true);
        var disconnectingStore = new RedisTaskStore(redis, mapper, clock) {
            @Override
            List<String> enqueue(StoredTask task, String key, String fingerprint, long retentionMs) {
                List<String> result = super.enqueue(task, key, fingerprint, retentionMs);
                if (loseEnqueue.getAndSet(false)) throw new RedisConnectionFailureException("Lost enqueue response");
                return result;
            }

            @Override
            List<String> run(String operation, String... arguments) {
                List<String> result = super.run(operation, arguments);
                if (operation.equals("claim") && loseClaim.getAndSet(false)) {
                    throw new RedisConnectionFailureException("Lost claim response");
                }
                return result;
            }
        };
        TaskQueueService unreliable = newQueue(disconnectingStore, 3, 0, 30, 100);
        var request = new CreateTaskRequest("example", mapper.createObjectNode(), 1, null);
        assertThatThrownBy(() -> unreliable.enqueue(request, "lost-response"))
                .isInstanceOf(RedisConnectionFailureException.class);
        Task task = unreliable.enqueue(request, "lost-response");
        assertThat(queue.stats()).containsEntry("queued", 1L);

        assertThatThrownBy(() -> unreliable.claim("worker-a")).isInstanceOf(RedisConnectionFailureException.class);
        assertThat(queue.claim("worker-b")).isEmpty();
        assertThat(queue.stats()).containsEntry("queued", 0L).containsEntry("processing", 1L);
        clock.advance(1_000);
        queue.recoverExpired();
        clock.advance(2_000);
        ClaimedTask replacement = queue.claim("worker-b").orElseThrow();
        assertThat(replacement.task().id()).isEqualTo(task.id());
        assertThat(replacement.task().attempts()).isEqualTo(2);
    }

    @Test
    void preservesLegacyDataAcrossServiceRestarts() throws Exception {
        String id = UUID.randomUUID().toString();
        String legacy = """
                {"id":"%s","type":"legacy","payload":{"empty":[],"large":9007199254740993},"priority":4,
                "status":"PROCESSING","availableAt":"%s","createdAt":"%s","updatedAt":"%s","attempts":1,"workerId":"old"}
                """.formatted(id, START, START, START);
        redis.opsForHash().put("task-queue:tasks", id, legacy);
        queue.importLegacyTasks();
        assertThat(queue.find(id).orElseThrow().leaseExpiresAt()).isEqualTo(START);
        queue.recoverExpired();
        clock.advance(2_000);
        TaskQueueService restarted = newQueue(3, 0, 30, 100);
        restarted.importLegacyTasks();
        ClaimedTask claim = restarted.claim("replacement").orElseThrow();
        assertThat(claim.task().id()).isEqualTo(id);
        assertThat(claim.task().payload().get("large").longValue()).isEqualTo(9_007_199_254_740_993L);
        assertThat(claim.task().payload().get("empty").isArray()).isTrue();
        assertThat(claim.task().attempts()).isEqualTo(2);
        assertThat(redis.opsForHash().get("task-queue:tasks", id)).isEqualTo(legacy);
    }

    @Test
    void retainsAnActiveLeaseAcrossRedisRestart() throws Exception {
        assumeTrue(container != null, "Redis restart requires the disposable Testcontainer");
        Task task = enqueue(4, null);
        ClaimedTask claim = queue.claim("worker-a").orElseThrow();

        container.getDockerClient().restartContainerCmd(container.getContainerId()).exec();
        var bindings = container.getCurrentContainerInfo().getNetworkSettings().getPorts()
                .getBindings().get(ExposedPort.tcp(6379));
        assertThat(bindings).isNotEmpty();
        connectToRedis(container.getHost(), Integer.parseInt(bindings[0].getHostPortSpec()));
        queue = newQueue(3, 0, 30, 100);
        await().atMost(Duration.ofSeconds(15)).ignoreExceptions().untilAsserted(() -> {
            assertThat(queue.find(task.id()).orElseThrow()).isEqualTo(claim.task());
            assertThat(indexSize("processing")).isEqualTo(1);
        });
        assertThat(queue.complete(task.id(), claim.claimToken()).status()).isEqualTo(TaskStatus.COMPLETED);
    }

    @Test
    void rejectsInvalidCommandsAndWrongIndexTypesWithoutPartialWrites() throws Exception {
        Task queued = enqueue(4, null);
        assertThatThrownBy(() -> queue.complete("missing", "token")).isInstanceOf(TaskNotFoundException.class);
        assertThatThrownBy(() -> queue.complete(queued.id(), "token")).isInstanceOf(TaskConflictException.class);
        assertThatThrownBy(() -> queue.replay(queued.id())).isInstanceOf(TaskConflictException.class);
        assertThat(queue.find(queued.id()).orElseThrow()).isEqualTo(queued);
        redis.opsForValue().set(PREFIX + "ready:9", "wrong-type");
        assertThatThrownBy(() -> enqueue(9, null)).isInstanceOf(RuntimeException.class);
        assertThat(redis.opsForHash().size(PREFIX + "tasks")).isEqualTo(1);
        assertThat(indexSize("ready:4")).isEqualTo(1);
    }

    @Test
    void exposesClaimTokenOnlyOnClaimAndValidatesWorkerAcknowledgmentsOverHttp() throws Exception {
        var mvc = MockMvcBuilders.standaloneSetup(new TaskQueueController(queue))
                .setControllerAdvice(new ApiExceptionHandler())
                .setMessageConverters(new MappingJackson2HttpMessageConverter(mapper)).build();
        mvc.perform(post("/tasks/claim").contentType(MediaType.APPLICATION_JSON).content("{\"workerId\":\"a\"}"))
                .andExpect(status().isNoContent());
        mvc.perform(post("/tasks").contentType(MediaType.APPLICATION_JSON)
                .content("{\"type\":\"\",\"payload\":{},\"priority\":10}"))
                .andExpect(status().isBadRequest());
        var created = mvc.perform(post("/tasks").contentType(MediaType.APPLICATION_JSON)
                .content("{\"type\":\"email.digest\",\"payload\":{\"accountId\":\"123\"},\"priority\":7}"))
                .andExpect(status().isCreated()).andExpect(jsonPath("$.status").value("QUEUED"))
                .andReturn().getResponse().getContentAsString();
        String id = mapper.readTree(created).get("id").asText();
        var claimed = mvc.perform(post("/tasks/claim").contentType(MediaType.APPLICATION_JSON).content("{\"workerId\":\"a\"}"))
                .andExpect(status().isOk()).andExpect(jsonPath("$.id").value(id))
                .andExpect(jsonPath("$.claimToken").isNotEmpty()).andReturn().getResponse().getContentAsString();
        String token = mapper.readTree(claimed).get("claimToken").asText();
        mvc.perform(get("/tasks/{id}", id)).andExpect(status().isOk())
                .andExpect(jsonPath("$.claimToken").doesNotHaveJsonPath());
        mvc.perform(post("/tasks/{id}/complete", id).contentType(MediaType.APPLICATION_JSON).content("{}"))
                .andExpect(status().isBadRequest());
        mvc.perform(post("/tasks/{id}/complete", id).contentType(MediaType.APPLICATION_JSON)
                .content("{\"claimToken\":\"stale\"}")).andExpect(status().isConflict());
        mvc.perform(post("/tasks/{id}/complete", id).contentType(MediaType.APPLICATION_JSON)
                .content(mapper.createObjectNode().put("claimToken", token).toString()))
                .andExpect(status().isOk()).andExpect(jsonPath("$.status").value("COMPLETED"));
    }

    @Test
    void processesOneThousandJobsWithTenCompetingWorkers() throws Exception {
        for (int index = 0; index < 1_000; index++) enqueue(index % 10, null);
        List<Callable<Set<String>>> workers = new ArrayList<>();
        for (int index = 0; index < 10; index++) {
            String worker = "worker-" + index;
            workers.add(() -> {
                Set<String> claimedIds = new HashSet<>();
                for (var next = queue.claim(worker); next.isPresent(); next = queue.claim(worker)) {
                    ClaimedTask claim = next.orElseThrow();
                    assertThat(claimedIds.add(claim.task().id())).isTrue();
                    assertThat(claim.task().attempts()).isEqualTo(1);
                    queue.complete(claim.task().id(), claim.claimToken());
                }
                return claimedIds;
            });
        }
        var pool = Executors.newFixedThreadPool(10);
        try {
            Set<String> all = new HashSet<>();
            for (var result : pool.invokeAll(workers, 30, TimeUnit.SECONDS)) {
                for (String id : result.get()) assertThat(all.add(id)).isTrue();
            }
            assertThat(all).hasSize(1_000);
            assertThat(queue.stats().values()).containsOnly(0L);
        } finally {
            pool.shutdownNow();
        }
    }

    private TaskQueueService newQueue(int attempts, double jitter, long retryMaxSeconds, int batchSize) {
        return newQueue(new RedisTaskStore(redis, mapper, clock), attempts, jitter, retryMaxSeconds, batchSize);
    }

    private TaskQueueService newQueue(RedisTaskStore store, int attempts, double jitter, long retryMaxSeconds,
            int batchSize) {
        TaskQueueProperties properties = new TaskQueueProperties(attempts, Duration.ofSeconds(2),
                Duration.ofSeconds(retryMaxSeconds), jitter, Duration.ofSeconds(1), Duration.ofSeconds(3),
                Duration.ofDays(1), batchSize, 1000);
        return new TaskQueueService(store, properties, mapper, registry, () -> 0.5);
    }

    private Task enqueue(int priority, Instant availableAt) throws Exception {
        return queue.enqueue(new CreateTaskRequest("test", mapper.readTree("{\"example\":true}"), priority, availableAt), null);
    }

    private long indexSize(String key) {
        return redis.opsForZSet().size(PREFIX + key);
    }

    private static boolean conflictsWith(Runnable operation) {
        try {
            operation.run();
            return false;
        } catch (TaskConflictException expected) {
            return true;
        }
    }

    private static <T> List<T> race(Callable<T> first, Callable<T> second) throws Exception {
        var ready = new java.util.concurrent.CyclicBarrier(2);
        var pool = Executors.newFixedThreadPool(2);
        try {
            var results = pool.<T>invokeAll(List.of(() -> { ready.await(); return first.call(); },
                    () -> { ready.await(); return second.call(); }), 10, TimeUnit.SECONDS);
            return List.of(results.get(0).get(), results.get(1).get());
        } finally {
            pool.shutdownNow();
        }
    }

    private static final class ManualClock extends Clock {
        private final AtomicLong time = new AtomicLong(START.toEpochMilli());

        @Override
        public ZoneId getZone() { return ZoneOffset.UTC; }

        @Override
        public Clock withZone(ZoneId zone) { return Clock.fixed(instant(), zone); }

        @Override
        public Instant instant() { return Instant.ofEpochMilli(time.get()); }

        void advance(long milliseconds) { time.addAndGet(milliseconds); }
    }
}
