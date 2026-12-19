"""Tiny model of an Iceberg table: atomic MERGE commits produce immutable snapshots."""
from __future__ import annotations

import copy


class Table:
    def __init__(self, key: str):
        self.key = key
        self.snapshots: list[tuple[int, dict]] = [(0, {})]

    @property
    def current(self) -> dict:
        return self.snapshots[-1][1]

    def merge(self, updates: list[dict], ts: int) -> dict:
        new = copy.deepcopy(self.current)
        stats = {"updated": 0, "inserted": 0}
        for u in updates:
            k = u[self.key]
            if k in new:
                new[k].update({c: v for c, v in u.items() if c != self.key})
                stats["updated"] += 1
            else:
                new[k] = dict(u)
                stats["inserted"] += 1
        self.snapshots.append((ts, new))             # single atomic commit
        return stats

    def as_of(self, ts: int) -> dict:
        eligible = [s for s in self.snapshots if s[0] <= ts]
        if not eligible:
            raise ValueError("no snapshot at or before that time")
        return eligible[-1][1]
