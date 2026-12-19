#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Explore the two range sinks, including outstanding I/O on shutdown."""

from collections import deque
from dataclasses import dataclass, replace
import argparse
import json
from pathlib import Path

PAGES = 5
READING = -1


@dataclass(frozen=True)
class State:
    issued: int = 0
    # -1 until the read finishes, then a mask of remaining destinations.
    pending: int = 0
    queues: tuple = (0, 0)
    writes: tuple = (0, 0)
    stopped: str = ""

    def references(self):
        return tuple(
            x
            for x in (self.issued if self.pending else 0, *self.queues, *self.writes)
            if x
        )

    def live(self):
        return len(set(self.references()))

    def rank(self):
        return (
            (1 + 8 * (PAGES - self.issued) if not self.stopped else 0)
            + (7 if self.pending == READING else 3 * self.pending.bit_count())
            + 2 * sum(map(bool, self.queues))
            + sum(map(bool, self.writes))
        )

    def stop(self, reason):
        return replace(
            self,
            stopped=reason,
            queues=(0, 0),
            pending=READING if self.pending == READING else 0,
        )


def steps(s, limit, masks):
    if not s.stopped:
        if s.issued == PAGES and s.live() == 0:
            return
        yield "cancel or abort", s.stop("cancel")
        if s.pending == 0 and s.issued < PAGES:
            if s.live() < limit:
                yield (
                    "grant and issue read",
                    replace(s, issued=s.issued + 1, pending=READING),
                )
            else:
                yield "refuse and abort", s.stop("refused")
        elif s.pending == READING:
            for mask in masks:
                yield f"read page {s.issued} for mask {mask}", replace(s, pending=mask)
        elif s.pending:
            dst = 0 if s.pending & 1 else 1
            if not s.queues[dst]:
                q = list(s.queues)
                q[dst] = s.issued
                yield (
                    f"send {s.issued} to {dst}",
                    replace(s, pending=s.pending & ~(1 << dst), queues=tuple(q)),
                )
    elif s.pending:
        assert s.pending == READING
        yield "discard cancelled read", replace(s, pending=0)
    for dst in range(2):
        q, w = list(s.queues), list(s.writes)
        if w[dst]:
            w[dst] = 0
            yield f"finish write {dst}", replace(s, writes=tuple(w))
        elif q[dst]:
            w[dst], q[dst] = q[dst], 0
            yield f"start write {dst}", replace(s, writes=tuple(w), queues=tuple(q))


def trial(limit, split_only):
    initial = State()
    queue = deque([initial])
    pred = {initial: None}
    peak = initial
    refusal = None
    edges = 0
    max_refs = 0
    terminals = set()
    masks = (3,) if split_only else (0, 1, 2, 3)
    while queue:
        s = queue.popleft()
        assert s.live() <= limit
        max_refs = max(max_refs, len(s.references()))
        if peak.live() < s.live():
            peak = s
        if s.stopped == "refused" and refusal is None:
            refusal = s
        succ = list(steps(s, limit, masks))
        if not succ:
            assert s.live() == 0 and (s.stopped or s.issued == PAGES)
            terminals.add(s.stopped or "complete")
        for action, t in succ:
            assert t.rank() < s.rank(), (s, action, t)
            edges += 1
            if t not in pred:
                pred[t] = s, action
                queue.append(t)

    def trace(s):
        path = []
        while s and pred[s]:
            s, step = pred[s]
            path.append(step)
        return path[::-1]

    return dict(
        limit=limit,
        split_only=split_only,
        input_pages=PAGES,
        states=len(pred),
        edges=edges,
        max_live=peak.live(),
        max_references=max_refs,
        outcomes=sorted(terminals),
        shortest_peak=trace(peak),
        shortest_refusal=trace(refusal),
    )


def run():
    arbitrary = trial(5, False)
    short = trial(4, False)
    split = trial(5, True)
    assert arbitrary["max_live"] == 5 and not arbitrary["shortest_refusal"]
    assert short["shortest_refusal"]
    assert split["max_live"] < 5 and not split["shortest_refusal"]
    return [arbitrary, short, split]


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable Python assertions")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", type=Path)
    args = parser.parse_args()
    records = run()
    if args.check:
        assert json.loads(args.check.read_text()) == records
        print("Routing evidence matches")
    else:
        print(json.dumps(records, indent=2, sort_keys=True))
