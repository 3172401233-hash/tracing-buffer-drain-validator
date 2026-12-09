"""Trace fragment assembly with generation fencing and chain validation."""

from __future__ import annotations

from collections import defaultdict, deque
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple

from .models import Span
from .sampling import SamplingManager


INGEST_ACCEPTED = "accepted"
INGEST_DUPLICATE = "duplicate"
INGEST_CROSS_GENERATION = "cross_generation"


@dataclass
class TraceAssembly:
    trace_id: str
    policy_version: int
    first_seen_ms: float
    spans: Dict[str, Span] = field(default_factory=dict)
    authoritative_generation: Optional[str] = None
    last_seen_ms: float = 0.0
    closed: bool = False
    quarantined: bool = False
    conflicting_generations: List[str] = field(default_factory=list)
    duplicate_events: int = 0
    cross_generation_events: int = 0

    def __post_init__(self) -> None:
        self.last_seen_ms = self.first_seen_ms

    def add(self, span: Span) -> str:
        self.last_seen_ms = max(self.last_seen_ms, span.started_ms, 0.0)
        existing = self.spans.get(span.span_id)
        if existing is not None:
            if existing == span:
                self.duplicate_events += 1
                return INGEST_DUPLICATE
            raise ValueError(
                "conflicting span identity {} in trace {}".format(span.span_id, self.trace_id)
            )

        if self.authoritative_generation is None:
            self.authoritative_generation = span.generation

        if span.generation != self.authoritative_generation:
            if span.generation not in self.conflicting_generations:
                self.conflicting_generations.append(span.generation)
            self.quarantined = True
            self.cross_generation_events += 1
            return INGEST_CROSS_GENERATION

        self.spans[span.span_id] = span
        return INGEST_ACCEPTED

    def memory_bytes(self) -> int:
        return sum(span.encoded_size for span in self.spans.values())

    def completeness_issue(self) -> Optional[str]:
        if self.quarantined:
            return "cross-generation fragments:{}".format(
                ",".join(self.conflicting_generations)
            )
        if not self.spans:
            return "empty-trace"

        span_ids = set(self.spans)
        for span in self.spans.values():
            if not span.is_root and span.parent_span_id not in span_ids:
                return "missing-parent:{}->{}".format(
                    span.span_id, span.parent_span_id
                )

        roots = [span for span in self.spans.values() if span.is_root]
        if len(roots) != 1:
            return "root-count-{}".format(len(roots))

        children: Dict[str, List[str]] = defaultdict(list)
        indegree: Dict[str, int] = {span_id: 0 for span_id in self.spans}
        for span in self.spans.values():
            if not span.is_root:
                children[span.parent_span_id].append(span.span_id)
                indegree[span.span_id] += 1

        queue = deque(sorted(span_id for span_id, degree in indegree.items() if degree == 0))
        ordered: List[str] = []
        while queue:
            current = queue.popleft()
            ordered.append(current)
            for child_id in sorted(children.get(current, [])):
                indegree[child_id] -= 1
                if indegree[child_id] == 0:
                    queue.append(child_id)

        if len(ordered) != len(self.spans):
            return "cycle-detected"
        return None

    def ordered_spans(self) -> List[Span]:
        issue = self.completeness_issue()
        if issue is not None:
            raise ValueError("cannot order incomplete trace {}: {}".format(self.trace_id, issue))

        children: Dict[str, List[str]] = defaultdict(list)
        indegree: Dict[str, int] = {span_id: 0 for span_id in self.spans}
        root_id = next(span.span_id for span in self.spans.values() if span.is_root)
        for span in self.spans.values():
            if not span.is_root:
                children[span.parent_span_id].append(span.span_id)
                indegree[span.span_id] += 1

        queue = deque([root_id])
        ordered_ids: List[str] = []
        while queue:
            current = queue.popleft()
            ordered_ids.append(current)
            for child_id in sorted(children.get(current, [])):
                indegree[child_id] -= 1
                if indegree[child_id] == 0:
                    queue.append(child_id)
        return [self.spans[span_id] for span_id in ordered_ids]


class TraceAssembler:
    def __init__(self, sampling: SamplingManager) -> None:
        self.sampling = sampling
        self.assemblies: Dict[str, TraceAssembly] = {}
        self.trace_order: List[str] = []
        self.duplicate_span_events = 0
        self.cross_generation_events = 0
        self.accepted_span_events = 0

    def ingest(self, span: Span, now_ms: float) -> Tuple[str, TraceAssembly]:
        assembly = self.assemblies.get(span.trace_id)
        if assembly is None:
            policy = self.sampling.pin(span.trace_id)
            assembly = TraceAssembly(
                trace_id=span.trace_id,
                policy_version=policy.version,
                first_seen_ms=now_ms,
            )
            self.assemblies[span.trace_id] = assembly
            self.trace_order.append(span.trace_id)

        result = assembly.add(span)
        if result == INGEST_ACCEPTED:
            self.accepted_span_events += 1
        elif result == INGEST_DUPLICATE:
            self.duplicate_span_events += 1
        elif result == INGEST_CROSS_GENERATION:
            self.cross_generation_events += 1
        return result, assembly

    def close(self, trace_id: str) -> None:
        assembly = self.assemblies.get(trace_id)
        if assembly is not None:
            assembly.closed = True

    def discard(self, trace_id: str) -> Optional[TraceAssembly]:
        return self.assemblies.pop(trace_id, None)
