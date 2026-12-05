from __future__ import annotations

import json
import platform
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from kitchenkernel.guards import ApprovalInput
from kitchenkernel.kernel import (
    DeterministicFaultDouble,
    EveningCycleEngine,
    PlannedProposal,
)
from kitchenkernel.reconciler import FaultyQuickCommerceProvider, OrderReconciler
from kitchenkernel.store import (
    CartItem,
    EventType,
    HouseholdManual,
    IngressRouter,
    KitchenStore,
)


def _percentile(sorted_vals: list[float], pct: float) -> float:
    if not sorted_vals:
        return 0.0
    idx = min(len(sorted_vals) - 1, max(0, int(round((pct / 100.0) * (len(sorted_vals) - 1)))))
    return round(sorted_vals[idx], 3)


def _seed(store: KitchenStore) -> IngressRouter:
    store.upsert_household(
        HouseholdManual(
            tenant_id="hh_bench",
            display_name="Benchmark Household",
            address_hash="addr_bench",
            dietary_tags=["jain"],
            severe_allergens=["gluten"],
            daily_grocery_cap_paise=100_000,
            max_cycle_llm_micro_paise=150_000,
            standing_menu=["Dal Khichdi"],
            pantry_items={"moong_dal": 1.0, "rice": 2.0},
        )
    )
    return IngressRouter(store)


def bench_ledger_writes(num_events: int = 500) -> dict[str, Any]:
    latencies_ms: list[float] = []
    with tempfile.TemporaryDirectory() as tmp:
        store = KitchenStore(Path(tmp) / "ledger_bench.db")
        router = _seed(store)
        scope = router.issue_family_scope("hh_bench", "parent_1")

        t0 = time.perf_counter()
        for i in range(num_events):
            cycle_id = f"cyc_{i // 10}"
            ev_type = EventType.CYCLE_STARTED if (i % 10 == 0) else EventType.GUARD_BLOCKED
            start = time.perf_counter()
            store.append_event(
                scope,
                cycle_id,
                ev_type,
                {"seq_idx": i, "guard": "BenchGuard", "code": "BENCH_EVENT"},
                created_at_ts=1000.0 + i,
            )
            latencies_ms.append((time.perf_counter() - start) * 1000.0)
        elapsed = time.perf_counter() - t0

    latencies_ms.sort()
    return {
        "events_written": num_events,
        "elapsed_sec": round(elapsed, 3),
        "writes_per_sec": round(num_events / elapsed, 1),
        "p50_ms": _percentile(latencies_ms, 50),
        "p95_ms": _percentile(latencies_ms, 95),
        "p99_ms": _percentile(latencies_ms, 99),
    }


def bench_confirm_burst(thread_count: int) -> dict[str, Any]:
    latencies_ms: list[float] = []
    errors = 0

    with tempfile.TemporaryDirectory() as tmp:
        store = KitchenStore(Path(tmp) / f"burst_{thread_count}.db")
        router = _seed(store)
        scope = router.issue_family_scope("hh_bench", "parent_1")
        provider = FaultyQuickCommerceProvider()
        reconciler = OrderReconciler(store, provider)
        planner = DeterministicFaultDouble(
            [
                PlannedProposal(
                    dishes=["Bhindi & Dal"],
                    items=[
                        CartItem(sku_name="bhindi", qty=0.5, unit="kg", price_paise=3000),
                        CartItem(sku_name="toor dal", qty=0.5, unit="kg", price_paise=8500),
                    ],
                )
            ]
        )
        engine = EveningCycleEngine(store, planner, reconciler)
        state = engine.plan_cycle(scope, "cyc_burst", "Jain dinner", now_ts=2000.0)
        assert state.active_proposal_digest is not None
        approval = ApprovalInput(
            kind="interactive_tap",
            proposal_digest=state.active_proposal_digest,
            msg_ts=2005.0,
        )

        def _worker(_: int) -> tuple[bool, float, bool]:
            s = time.perf_counter()
            try:
                out = engine.confirm_and_execute(scope, "cyc_burst", approval)
                return (out.duplicate_prevented, (time.perf_counter() - s) * 1000.0, False)
            except Exception:
                return (False, (time.perf_counter() - s) * 1000.0, True)

        with ThreadPoolExecutor(max_workers=thread_count) as pool:
            results = list(pool.map(_worker, range(thread_count)))

        dups = sum(1 for dup, _, err in results if dup and not err)
        errors = sum(1 for _, _, err in results if err)
        latencies_ms = sorted(lat for _, lat, _ in results)
        orders_placed = len(provider.orders)

    assert orders_placed == 1, f"Expected 1 order, got {orders_placed}"
    assert errors == 0, f"Encountered {errors} SQLITE_BUSY/runtime errors"

    return {
        "threads": thread_count,
        "orders_placed": orders_placed,
        "duplicates_blocked": dups,
        "sqlite_busy_or_errors": errors,
        "p50_ms": _percentile(latencies_ms, 50),
        "p95_ms": _percentile(latencies_ms, 95),
        "p99_ms": _percentile(latencies_ms, 99),
    }


def bench_ledger_replay(events_per_cycle: int = 50, iterations: int = 200) -> dict[str, Any]:
    latencies_ms: list[float] = []
    with tempfile.TemporaryDirectory() as tmp:
        store = KitchenStore(Path(tmp) / "replay_bench.db")
        router = _seed(store)
        scope = router.issue_family_scope("hh_bench", "parent_1")

        store.append_event(scope, "cyc_replay", EventType.CYCLE_STARTED, {"request": "Dinner"}, created_at_ts=1000.0)
        for i in range(1, events_per_cycle):
            store.append_event(
                scope,
                "cyc_replay",
                EventType.GUARD_BLOCKED,
                {"guard": "BenchGuard", "code": f"CODE_{i}", "llm_cost_micro_paise": 100},
                created_at_ts=1000.0 + i,
            )

        for _ in range(iterations):
            s = time.perf_counter()
            state = store.get_cycle_state(scope, "cyc_replay")
            latencies_ms.append((time.perf_counter() - s) * 1000.0)
            assert len(state.guard_blocks) == events_per_cycle - 1

    latencies_ms.sort()
    return {
        "events_replayed_per_call": events_per_cycle,
        "iterations": iterations,
        "p50_ms": _percentile(latencies_ms, 50),
        "p95_ms": _percentile(latencies_ms, 95),
        "p99_ms": _percentile(latencies_ms, 99),
    }


def main() -> None:
    report = {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "environment": {
            "python_version": platform.python_version(),
            "platform": platform.platform(),
        },
        "ledger_writes": bench_ledger_writes(500),
        "confirm_bursts": [
            bench_confirm_burst(12),
            bench_confirm_burst(32),
            bench_confirm_burst(64),
        ],
        "ledger_replay": bench_ledger_replay(50, 200),
    }
    out = Path("evals/latest_bench_results.json")
    out.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
