"""Immutable workflow definitions and an explicitly versioned execution contract."""

from __future__ import annotations

import hashlib
import inspect
import json
import math
import random
import re
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field
from graphlib import CycleError, TopologicalSorter
from typing import Any

_NAME = re.compile(r"^[A-Za-z][A-Za-z0-9_-]{0,63}$")
MAX_JSON_BYTES = 1_048_576


def _validate_json(value: Any, seen: set[int] | None = None) -> None:
    """Reject values JSON would silently coerce, so checkpoints round-trip exactly."""
    if value is None or isinstance(value, (bool, int, float, str)):
        if isinstance(value, str):
            try:
                value.encode("utf-8")
            except UnicodeEncodeError as exc:
                raise ValueError("JSON strings must not contain lone surrogates") from exc
        return
    if isinstance(value, (list, tuple, dict)):
        seen = set() if seen is None else seen
        if id(value) in seen:
            raise ValueError("circular reference is not JSON serializable")
        seen.add(id(value))
        try:
            items = value.items() if isinstance(value, dict) else enumerate(value)
            for key, item in items:
                if isinstance(value, dict):
                    if not isinstance(key, str):
                        raise TypeError(
                            f"JSON object keys must be strings, got {type(key).__name__}; "
                            "convert keys explicitly so checkpoints round-trip"
                        )
                    _validate_json(key, seen)
                _validate_json(item, seen)
        finally:
            seen.discard(id(value))
        return
    raise TypeError(f"value of type {type(value).__name__} is not JSON serializable")


def encode(value: Any) -> str:
    """Validate the persistence boundary; never pickle user-controlled data."""
    _validate_json(value)
    data = json.dumps(value, allow_nan=False, separators=(",", ":"), sort_keys=True)
    if len(data.encode()) > MAX_JSON_BYTES:
        raise ValueError("JSON payload exceeds 1 MiB; store large artifacts externally")
    return data


def _is_number(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool)


@dataclass(frozen=True)
class RetryPolicy:
    """Failed attempts consume the budget; interrupted attempts do not."""

    max_attempts: int = 3
    initial_delay: float = 0.25
    max_delay: float = 30.0
    jitter: bool = False
    non_retryable: tuple[type[Exception], ...] = ()

    def __post_init__(self) -> None:
        if type(self.max_attempts) is not int or self.max_attempts < 1:
            raise ValueError("max_attempts must be a positive integer")
        for value in (self.initial_delay, self.max_delay):
            if not _is_number(value) or not math.isfinite(value) or value < 0:
                raise ValueError("retry delays must be finite and nonnegative")
        if self.max_delay < self.initial_delay:
            raise ValueError("max_delay must be >= initial_delay")
        if type(self.jitter) is not bool:
            raise ValueError("jitter must be a boolean")
        if isinstance(self.non_retryable, (str, type)) or not hasattr(
            self.non_retryable, "__iter__"
        ):
            raise ValueError("non_retryable must be a tuple of Exception subclasses")
        object.__setattr__(self, "non_retryable", tuple(self.non_retryable))
        if any(
            not isinstance(cls, type) or not issubclass(cls, Exception)
            for cls in self.non_retryable
        ):
            raise ValueError("non_retryable must contain Exception subclasses")

    def delay(self, failures: int) -> float:
        # Bound the exponent before multiplying, even for extreme user budgets.
        ceiling = min(self.max_delay, self.initial_delay * 2.0 ** min(max(0, failures - 1), 60))
        return ceiling * random.random() if self.jitter else ceiling

    def can_retry(self, error: Exception, failures: int) -> bool:
        """Classify a failed attempt without drawing or scheduling a delay."""
        return failures < self.max_attempts and not isinstance(error, self.non_retryable)


@dataclass(frozen=True)
class Context:
    run_id: str
    task_name: str
    attempt: int
    input: Any
    dependencies: Mapping[str, Any]
    signal: Any = None

    @property
    def idempotency_key(self) -> str:
        """Stable across retries and process restarts for this logical step."""
        return hashlib.sha256(f"{self.run_id}:{self.task_name}".encode()).hexdigest()


@dataclass(frozen=True)
class Task:
    name: str
    fn: Callable[[Context], Awaitable[Any]]
    needs: tuple[str, ...] = ()
    retry: RetryPolicy = field(default_factory=RetryPolicy)
    timeout: float = 60.0
    wait_for: str | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.name, str) or not _NAME.fullmatch(self.name):
            raise ValueError(f"invalid task name: {self.name!r}")
        if not inspect.iscoroutinefunction(self.fn):
            raise TypeError(f"{self.name}: task function must be async")
        if not isinstance(self.retry, RetryPolicy):
            raise TypeError(f"{self.name}: retry must be a RetryPolicy")
        if not _is_number(self.timeout) or not math.isfinite(self.timeout) or self.timeout <= 0:
            raise ValueError("timeout must be finite and positive")
        if self.wait_for is not None and (
            not isinstance(self.wait_for, str) or not _NAME.fullmatch(self.wait_for)
        ):
            raise ValueError(f"{self.name}: invalid signal name: {self.wait_for!r}")
        if isinstance(self.needs, str) or not hasattr(self.needs, "__iter__"):
            raise ValueError(f"{self.name}: needs must be a tuple of task names")
        object.__setattr__(self, "needs", tuple(self.needs))
        if any(not isinstance(dep, str) or not _NAME.fullmatch(dep) for dep in self.needs):
            raise ValueError(f"{self.name}: dependency names must be valid task names")
        if len(set(self.needs)) != len(self.needs):
            raise ValueError(f"{self.name}: duplicate dependencies")


@dataclass(frozen=True)
class Workflow:
    name: str
    tasks: tuple[Task, ...]
    version: str = "1"

    def __post_init__(self) -> None:
        if isinstance(self.tasks, (str, Task)) or not hasattr(self.tasks, "__iter__"):
            raise ValueError("workflow tasks must be a tuple of Task values")
        object.__setattr__(self, "tasks", tuple(self.tasks))
        if any(not isinstance(task, Task) for task in self.tasks):
            raise TypeError("workflow tasks must be Task values")
        if (
            not isinstance(self.name, str)
            or not _NAME.fullmatch(self.name)
            or not isinstance(self.version, str)
            or not self.version
            or len(self.version) > 128
        ):
            raise ValueError("workflow needs a valid name and a version of 1–128 characters")
        if not self.tasks:
            raise ValueError("workflow must contain at least one task")
        names = {task.name for task in self.tasks}
        if len(names) != len(self.tasks):
            raise ValueError("task names must be unique")
        for task in self.tasks:
            missing = set(task.needs) - names
            if missing:
                raise ValueError(f"{task.name}: unknown dependencies {sorted(missing)}")
        try:
            tuple(TopologicalSorter({task.name: task.needs for task in self.tasks}).static_order())
        except CycleError as exc:
            raise ValueError("workflow contains a dependency cycle") from exc

    @property
    def manifest(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "version": self.version,
            "tasks": [
                {
                    "name": t.name,
                    "needs": sorted(t.needs),
                    "function": f"{t.fn.__module__}:{t.fn.__qualname__}",
                    "timeout": t.timeout,
                    "max_attempts": t.retry.max_attempts,
                    "initial_delay": t.retry.initial_delay,
                    "max_delay": t.retry.max_delay,
                    **({"jitter": True} if t.retry.jitter else {}),
                    **(
                        {
                            "non_retryable": sorted(
                                {
                                    f"{cls.__module__}:{cls.__qualname__}"
                                    for cls in t.retry.non_retryable
                                }
                            )
                        }
                        if t.retry.non_retryable
                        else {}
                    ),
                    **({"wait_for": t.wait_for} if t.wait_for is not None else {}),
                }
                for t in sorted(self.tasks, key=lambda task: task.name)
            ],
        }

    @property
    def fingerprint(self) -> str:
        return hashlib.sha256(encode(self.manifest).encode()).hexdigest()
