# SPDX-FileCopyrightText: Queuecumber contributors

"""Workload sizes and acceptance thresholds shared by runners and reports."""

SOAK_MINUTES = 360
SOAK_SECONDS = SOAK_MINUTES * 60
ROLLOUT_MINUTE = 90
WORKER_LOSS_MINUTE = 180
MAX_SEARCH_RATE = 256
RECOVERY_TRIALS = 20
RECOVERY_TARGET_SECONDS = 40
MIN_WARM_RUNS = 10_000
VISIBILITY_P95_MS = 2_000
