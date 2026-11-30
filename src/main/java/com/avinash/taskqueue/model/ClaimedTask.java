package com.avinash.taskqueue.model;

import com.fasterxml.jackson.annotation.JsonUnwrapped;

public record ClaimedTask(@JsonUnwrapped Task task, String claimToken) {
}
