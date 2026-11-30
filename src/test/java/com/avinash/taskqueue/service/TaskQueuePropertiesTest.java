package com.avinash.taskqueue.service;

import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import com.avinash.taskqueue.config.TaskQueueProperties;
import java.time.Duration;
import org.junit.jupiter.api.Test;

class TaskQueuePropertiesTest {
    private static final Duration SECOND = Duration.ofSeconds(1);

    @Test
    void rejectsNonpositiveLeasesAndExcessiveDuration() {
        assertThatIllegalArgumentException().isThrownBy(() -> properties(0, Duration.ZERO, SECOND));
        assertThatIllegalArgumentException().isThrownBy(() -> properties(0, SECOND, Duration.ofSeconds(2_000_000_000)));
        assertThatIllegalArgumentException().isThrownBy(() -> properties(0, Duration.ofSeconds(2), SECOND));
    }

    @Test
    void rejectsOutOfRangeJitterAndInvertedRetryBounds() {
        assertThatIllegalArgumentException().isThrownBy(() -> properties(1.1, SECOND, SECOND));
        assertThatIllegalArgumentException().isThrownBy(() -> properties(Double.NaN, SECOND, SECOND));
        assertThatIllegalArgumentException().isThrownBy(() -> new TaskQueueProperties(3, Duration.ofSeconds(2),
                SECOND, 0, SECOND, SECOND, SECOND, 10, 100));
    }

    private TaskQueueProperties properties(double jitter, Duration lease, Duration maxLease) {
        return new TaskQueueProperties(3, SECOND, SECOND, jitter, lease, maxLease, SECOND, 10, 100);
    }
}
