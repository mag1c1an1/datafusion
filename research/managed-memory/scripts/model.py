#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Bounded model checker. No Rust, Python packages, network or SMT solver needed."""

import argparse
from collections import defaultdict, deque
from dataclasses import dataclass, replace
import json
from pathlib import Path


def explore(start, successors, violation, drained, expect=None):
    """Check every reachable state, including pending and freeing states."""
    queue = deque([start])
    parents = {start: None}
    backwards = defaultdict(list)
    ends = set()
    edges = 0
    while queue:
        s = queue.popleft()
        error = violation(s)
        if error:
            assert error == expect, (s, error, expect)
            trace = []
            while parents[s] is not None:
                s, step = parents[s]
                trace.append(step)
            return {"violation": error, "shortest_steps": trace[::-1]}
        if drained(s):
            ends.add(s)
        for action, t in successors(s):
            edges += 1
            backwards[t].append(s)
            if t not in parents:
                parents[t] = s, action
                queue.append(t)
    assert expect is None, f"mutation survived: {expect}"
    # Reverse reachability is existential. Infinite aliasing, an I/O hang or
    # starvation can still prevent cleanup if the environment does not cooperate.
    stack = list(ends)
    terminal_count = len(stack)
    while stack:
        for p in backwards[stack.pop()]:
            if p not in ends:
                ends.add(p)
                stack.append(p)
    assert len(ends) == len(parents)
    return {
        "states": len(parents),
        "edges": edges,
        "drained_states": terminal_count,
        "states_with_cleanup_path": len(ends),
    }


def swap(items, i, value):
    return items[:i] + (value,) + items[i + 1 :]


# Old block, possible replacement, spill workspace, competitor. Authorization
# of a whole replacement is just another allocation while the old one lives.
BLOCKS = (("old", 0, 1), ("new", 0, 2), ("work", 0, 1), ("peer", 1, 2))
LIMITS = (3, 2)
ROOT = 4
LIVE = {"backed", "one", "two", "freeing"}


@dataclass(frozen=True)
class Memory:
    stages: tuple = ("free",) * len(BLOCKS)
    held: tuple = (0, 0)
    root: int = 0
    closed: int = 0


def check_memory(s):
    required = [0, 0]
    live = [0, 0]
    for stage, (_, q, size) in zip(s.stages, BLOCKS):
        if stage in LIVE:
            live[q] += size
        if stage not in ("free", "checked"):
            required[q] += size
    if any(n > h for n, h in zip(live, s.held)):
        return "live allocation without sufficient charge"
    if s.root > ROOT:
        return "node limit"
    if any(h > limit for h, limit in zip(s.held, LIMITS)):
        return "query limit"
    if tuple(required) != s.held or sum(s.held) != s.root:
        return "missing or duplicate permit"


def memory_steps(s, bug):
    for q in range(len(LIMITS)):
        if not (s.closed >> q) & 1:
            t = replace(s, closed=s.closed | (1 << q))
            if bug == "premature_retirement" and any(
                stage == "one" and owner == q
                for stage, (_, owner, _) in zip(s.stages, BLOCKS)
            ):
                t = replace(t, held=swap(t.held, q, 0), root=t.root - t.held[q])
            yield f"retire q{q}", t

    for i, (name, q, n) in enumerate(BLOCKS):
        stage = s.stages[i]
        closed = (s.closed >> q) & 1

        def step(action, dest, change=0):
            return f"{action} {name}", Memory(
                swap(s.stages, i, dest),
                swap(s.held, q, s.held[q] + change),
                s.root + change,
                s.closed,
            )

        if stage == "free" and not closed:
            if s.held[q] + n <= LIMITS[q] and s.root + n <= ROOT:
                if bug in ("stale_query_check", "stale_node_check"):
                    yield step("check", "checked")
                else:
                    yield step("authorize", "pending", n)
            # Mutant combines delta-only admission and a moving backend in
            # one transition to expose the instant both blocks exist.
            if (
                bug == "delta_move"
                and name == "new"
                and s.stages[0] == "one"
                and s.held[q] + 1 <= LIMITS[q]
                and s.root + 1 <= ROOT
            ):
                yield step("charge only growth and allocate", "backed", 1)
        elif stage == "checked":
            yield step("cancel", "free")
            # Only one of the two limits is rechecked under the lock.
            current = (
                s.root + n <= ROOT
                if bug == "stale_query_check"
                else s.held[q] + n <= LIMITS[q]
            )
            if not closed and current:
                yield step("commit stale check", "pending", n)
        elif stage == "pending":
            yield step("fail or cancel", "free", -n)
            yield step("allocate", "backed")
        elif stage == "backed":
            if not closed:
                yield step("publish", "one")
            yield step("discard unpublished", "freeing")
        elif stage == "one":
            yield step("alias", "two", n if bug == "double_count" else 0)
            yield step("drop final", "freeing", -n if bug == "early_free" else 0)
        elif stage == "two":
            yield step("drop one", "one", -n if bug == "alias_drop" else 0)
        elif stage == "freeing":
            yield step("backend freed", "freed")
        elif stage == "freed":
            yield step("return charge", "free", -n)


def memory(bug=None, expect=None):
    return explore(
        Memory(),
        lambda s: memory_steps(s, bug),
        check_memory,
        lambda s: s.closed == 3 and all(p == "free" for p in s.stages),
        expect,
    )


# A small lease model independent of the direct ledger. Floors are immutable
# until retirement. Two clients may be pending, using or returning charges.
@dataclass(frozen=True)
class Lease:
    cap: int = 2
    retired: bool = False
    requests: tuple = ((0, 0, False),) * 2  # size, growth receipt, published

    def used(self):
        return sum(r[0] for r in self.requests)

    def keep(self):
        return max(self.used(), 0 if self.retired else 2)


def check_lease(s):
    if s.cap < s.keep():
        return "active floor or in-flight use lost"
    if s.cap > 4:
        return "lease exceeds parent"


def lease_steps(s, bug):
    if not s.retired:
        yield "retire", replace(s, retired=True, cap=s.used())
        if s.cap > s.keep():
            yield f"reclaim {s.cap - s.keep()}", replace(s, cap=s.keep())
    for i, (n, grown, live) in enumerate(s.requests):

        def store(size=0, receipt=0, published=False):
            return swap(s.requests, i, (size, receipt, published))

        if n == 0 and not s.retired:
            for size in range(1, 5 - s.used()):
                deficit = max(0, s.used() + size - s.cap)
                preferred = max(2, deficit) if deficit else 0
                added = preferred if preferred + s.cap <= 4 else deficit
                yield (
                    f"request {i} size {size} grow {added}",
                    replace(s, cap=s.cap + added, requests=store(size, added)),
                )
        elif n and not live:
            # The checkout permits a pre-authorized allocation to finish even
            # during retirement. Either outcome conserves capacity here.
            yield f"publish {i}", replace(s, requests=store(n, 0, True))
            t = replace(s, requests=store())
            release = min(grown, t.cap - (t.used() if bug else t.keep()))
            yield (
                f"rollback {i} release {release}",
                replace(t, cap=t.used() if t.retired else t.cap - release),
            )
        elif live:
            t = replace(s, requests=store())
            yield f"free {i}", replace(t, cap=t.used() if t.retired else t.cap)


def lease(bug=False):
    return explore(
        Lease(),
        lambda s: lease_steps(s, bug),
        check_lease,
        lambda s: s.retired and s.cap == 0,
        "active floor or in-flight use lost" if bug else None,
    )


# Two tasks compete for two pages. Each needs a second page to finish.
# "failed" represents a controlled refusal and release of the first page.
def work_steps(state, wait):
    used = sum(
        {"idle": 0, "input": 1, "work": 2, "done": 0, "failed": 0}[p] for p in state
    )
    for i, stage in enumerate(state):
        if stage == "work":
            yield f"finish {i}", swap(state, i, "done")
        elif stage in ("idle", "input"):
            if used < 2:
                yield (
                    f"acquire {i}",
                    swap(state, i, "input" if stage == "idle" else "work"),
                )
            elif not wait:
                yield f"refuse {i}", swap(state, i, "failed")


def work(wait=False):
    def end(s):
        return all(p in ("failed", "done") for p in s)

    def stuck(s):
        if not end(s) and not list(work_steps(s, wait)):
            return "memory wait cycle"

    return explore(
        ("idle", "idle"),
        lambda s: work_steps(s, wait),
        stuck,
        end,
        "memory wait cycle" if wait else None,
    )


def run():
    insufficient = "live allocation without sufficient charge"
    bugs = {
        "premature_retirement": insufficient,
        "delta_move": insufficient,
        "early_free": insufficient,
        "alias_drop": insufficient,
        "double_count": "missing or duplicate permit",
        "stale_node_check": "node limit",
        "stale_query_check": "query limit",
    }
    negative = {bug: memory(bug, expected) for bug, expected in bugs.items()}
    negative["floor_rollback"] = lease(True)
    negative["wait_while_holding"] = work(True)
    return {
        "direct": memory(),
        "protected_floor": lease(),
        "fail_fast": work(),
        "negative_controls": negative,
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("run without Python optimization to enable assertions")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", type=Path)
    args = parser.parse_args()
    result = run()
    if args.check:
        assert result == json.loads(args.check.read_text())
        print("Model evidence matches")
    else:
        print(json.dumps(result, sort_keys=True, indent=2))
