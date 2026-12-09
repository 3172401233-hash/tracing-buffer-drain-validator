"""Conservative fixed-budget accounting for live drain queues."""

from __future__ import annotations

from collections import defaultdict
from typing import Dict

from .models import BudgetExceeded, MemoryBudget


class MemoryAccountant:
    def __init__(self, budget: MemoryBudget) -> None:
        self.budget = budget
        self.used_bytes = 0
        self.peak_bytes = 0
        self.category_bytes: Dict[str, int] = defaultdict(int)
        self.category_counts: Dict[str, int] = defaultdict(int)

    def _update_peak(self) -> None:
        if self.used_bytes > self.peak_bytes:
            self.peak_bytes = self.used_bytes

    def reserve(self, category: str, size: int, count: int = 1) -> None:
        if size < 0:
            raise ValueError("size must be non-negative")
        if self.used_bytes + size > self.budget.max_bytes:
            raise BudgetExceeded(
                "memory budget exceeded: used={} requested={} limit={}".format(
                    self.used_bytes, size, self.budget.max_bytes
                )
            )
        self.used_bytes += size
        self.category_bytes[category] += size
        self.category_counts[category] += count
        self._update_peak()

    def release(self, category: str, size: int, count: int = 1) -> None:
        size = min(size, self.category_bytes[category])
        self.used_bytes = max(0, self.used_bytes - size)
        self.category_bytes[category] -= size
        self.category_counts[category] = max(
            0, self.category_counts[category] - count
        )

    def move(self, source: str, destination: str, size: int, count: int = 1) -> None:
        self.release(source, size, count)
        self.reserve(destination, size, count)

    def within_budget(self) -> bool:
        return self.used_bytes <= self.budget.max_bytes
