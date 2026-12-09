"""Batch commit ledger with out-of-order ACK and replay fencing."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Dict, List, Optional, Set, Tuple

from .models import (
    AckEvent,
    AckRecord,
    BatchStatus,
    TraceBatch,
)


@dataclass(frozen=True)
class AckResult:
    batch_id: str
    accepted: bool
    status: str
    out_of_order: bool = False
    message: str = ""


class BatchLedger:
    def __init__(self) -> None:
        self.active_batches: Dict[str, TraceBatch] = {}
        self.acked_records: Dict[str, AckRecord] = {}
        self.committed_span_keys: Set[Tuple[str, str]] = set()
        self.dispatch_order: List[str] = []
        self.ack_order: List[str] = []
        self.dispatch_seq = 0
        self.out_of_order_acks = 0
        self.replay_blocked_acked = 0
        self.replay_blocked_in_flight = 0
        self.unknown_replays = 0
        self.duplicate_acks = 0

    def register(self, batch: TraceBatch) -> None:
        if batch.batch_id in self.active_batches or batch.batch_id in self.acked_records:
            raise ValueError("duplicate batch registration: {}".format(batch.batch_id))
        self.active_batches[batch.batch_id] = batch

    def mark_dispatched(self, batch_id: str, now_ms: float) -> TraceBatch:
        batch = self.active_batches.get(batch_id)
        if batch is None:
            if batch_id in self.acked_records:
                raise RuntimeError("cannot dispatch acknowledged batch {}".format(batch_id))
            raise KeyError(batch_id)
        if batch.status == BatchStatus.ACKED:
            raise RuntimeError("cannot dispatch acknowledged batch {}".format(batch_id))

        self.dispatch_seq += 1
        batch.dispatch_seq = self.dispatch_seq
        batch.dispatch_count += 1
        batch.attempt += 1
        batch.status = BatchStatus.IN_FLIGHT
        batch.dispatched_at = now_ms
        self.dispatch_order.append(batch_id)
        return batch

    def mark_retry_wait(self, batch_id: str, now_ms: float, error: str, retry_at: float) -> TraceBatch:
        batch = self.active_batches[batch_id]
        if batch.status == BatchStatus.ACKED:
            raise RuntimeError("cannot retry acknowledged batch {}".format(batch_id))
        batch.status = BatchStatus.RETRY_WAIT
        batch.last_error = error
        batch.retry_at = retry_at
        return batch

    def acknowledge(self, event: AckEvent) -> AckResult:
        if event.batch_id in self.acked_records:
            self.duplicate_acks += 1
            self.ack_order.append(event.batch_id)
            return AckResult(event.batch_id, True, BatchStatus.ACKED, message="duplicate-ack")

        batch = self.active_batches.get(event.batch_id)
        if batch is None:
            return AckResult(
                event.batch_id,
                False,
                "unknown",
                message="ack for unknown batch",
            )

        if not event.accepted:
            batch.last_error = event.error or "negative-ack"
            batch.status = BatchStatus.RETRY_WAIT
            batch.retry_at = event.at_ms + 250.0
            return AckResult(event.batch_id, False, BatchStatus.RETRY_WAIT, message="negative-ack")

        out_of_order = self._is_out_of_order(batch)
        if out_of_order:
            self.out_of_order_acks += 1

        record = AckRecord(
            batch_id=batch.batch_id,
            trace_id=batch.trace_id,
            at_ms=event.at_ms,
            dispatch_seq=batch.dispatch_seq,
            span_keys=tuple(batch.span_keys),
            generation=batch.generation,
            policy_version=batch.policy_version,
        )
        self.acked_records[batch.batch_id] = record
        self.ack_order.append(batch.batch_id)
        self.active_batches.pop(batch.batch_id, None)
        for key in record.span_keys:
            self.committed_span_keys.add(key)
        return AckResult(
            event.batch_id,
            True,
            BatchStatus.ACKED,
            out_of_order=out_of_order,
            message="acked",
        )

    def _is_out_of_order(self, batch: TraceBatch) -> bool:
        for earlier in self.active_batches.values():
            if earlier.dispatch_seq and earlier.dispatch_seq < batch.dispatch_seq:
                if earlier.status in (BatchStatus.IN_FLIGHT, BatchStatus.RETRY_WAIT):
                    return True
        return False

    def inspect_replay(self, batch_id: str) -> Tuple[str, Optional[TraceBatch], Optional[AckRecord]]:
        acked = self.acked_records.get(batch_id)
        if acked is not None:
            self.replay_blocked_acked += 1
            return "acked", None, acked
        batch = self.active_batches.get(batch_id)
        if batch is not None and batch.status == BatchStatus.IN_FLIGHT:
            self.replay_blocked_in_flight += 1
            return "in_flight", batch, None
        if batch is not None:
            return "queued", batch, None
        self.unknown_replays += 1
        return "unknown", None, None

    def pending_batch_ids(self) -> List[str]:
        return list(self.active_batches.keys())

    def acked_batch_ids(self) -> Set[str]:
        return set(self.acked_records)
