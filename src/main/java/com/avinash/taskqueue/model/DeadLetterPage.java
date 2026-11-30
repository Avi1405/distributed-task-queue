package com.avinash.taskqueue.model;

import java.util.List;

public record DeadLetterPage(List<Task> tasks, String nextCursor) {
}
