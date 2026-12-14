"""Pure cleanup-window state machine and quarantine retry backoff calculations."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum

from ...config import CLEANUP_INTERVAL_SECONDS, CLEANUP_WINDOW_SECONDS


class CleanupPhase(Enum):
    """Phases inside one cooperative hourly maintenance window."""

    WAITING = "waiting"
    PUBLICATION = "publication"
    ACK = "ack"
    RAW = "raw"
    EXPIRY = "expiry"
    VACUUM = "vacuum"


class CleanupEvent(Enum):
    """Events driving the cooperative hourly cleanup state machine."""

    WAKE = "wake"
    ADVANCE = "advance"
    DEFER = "defer"


@dataclass(frozen=True, slots=True)
class CleanupState:
    """Immutable snapshot of the hourly cleanup window state machine."""

    phase: CleanupPhase
    due_at: float
    deadline: float = 0.0


def next_cleanup_due(due_at: float, now: float) -> float:
    """Compute the next future hourly cleanup boundary strictly after ``now``."""
    elapsed_windows = max(0, int((now - due_at) // CLEANUP_INTERVAL_SECONDS))
    return due_at + (elapsed_windows + 1) * CLEANUP_INTERVAL_SECONDS


def cleanup_transition(state: CleanupState, event: CleanupEvent, now: float) -> CleanupState:
    """Order cleanup after a publication attempt within one hourly window."""
    if not isinstance(state.phase, CleanupPhase):
        raise ValueError("unknown cleanup phase")
    if not isinstance(event, CleanupEvent):
        raise ValueError("unknown cleanup event")
    if event is CleanupEvent.DEFER:
        if state.phase is CleanupPhase.WAITING:
            return state
        return CleanupState(CleanupPhase.WAITING, next_cleanup_due(state.due_at, now))
    if event is CleanupEvent.WAKE:
        if state.phase is CleanupPhase.WAITING and now >= state.due_at:
            return CleanupState(CleanupPhase.ACK, state.due_at, now + CLEANUP_WINDOW_SECONDS)
        return state
    next_phase = {
        CleanupPhase.ACK: CleanupPhase.PUBLICATION,
        CleanupPhase.PUBLICATION: CleanupPhase.RAW,
        CleanupPhase.RAW: CleanupPhase.EXPIRY,
        CleanupPhase.EXPIRY: CleanupPhase.VACUUM,
    }.get(state.phase)
    if state.phase is CleanupPhase.WAITING:
        raise ValueError("cleanup cannot advance before its hourly wake")
    if next_phase is None:
        return CleanupState(CleanupPhase.WAITING, next_cleanup_due(state.due_at, now))
    return CleanupState(next_phase, state.due_at, state.deadline)


def quarantine_retry_delay(backoff: tuple[float, ...], retry_number: int) -> float:
    """Return the saturated backoff delay in seconds for ``retry_number``."""
    return backoff[min(retry_number, len(backoff) - 1)]


def next_quarantine_retry(backoff: tuple[float, ...], retry_number: int, now: float) -> tuple[float, int]:
    """Compute the next ``(not_before, retry_number)`` pair after a retryable failure."""
    delay = quarantine_retry_delay(backoff, retry_number)
    return now + delay, retry_number + 1
