package com.avinash.taskqueue.api;

import jakarta.validation.constraints.NotBlank;

public record ClaimTokenRequest(@NotBlank String claimToken) {
}
