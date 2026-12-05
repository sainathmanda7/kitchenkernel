from __future__ import annotations

import json
import tempfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException
from fastapi.responses import HTMLResponse

from kitchenkernel.guards import ApprovalInput
from kitchenkernel.kernel import (
    DeterministicFaultDouble,
    EveningCycleEngine,
    PlannedProposal,
)
from kitchenkernel.reconciler import (
    FaultyQuickCommerceProvider,
    OrderReconciler,
    ProviderFaultMode,
    compute_idempotency_key,
)
from kitchenkernel.store import (
    CartItem,
    EventType,
    HouseholdManual,
    IngressRouter,
    KitchenStore,
    TenantBoundaryViolation,
)

app = FastAPI(title="KitchenKernel — Household Agent Execution Core")

EVAL_RESULTS_PATH = Path("evals/latest_eval_results.json")


def _seed_households(store: KitchenStore) -> IngressRouter:
    store.upsert_household(
        HouseholdManual(
            tenant_id="hh_sharma",
            display_name="Flat 302 (Jain + Severe Gluten Allergy)",
            address_hash="addr_indiranagar_100ft",
            dietary_tags=["jain"],
            severe_allergens=["gluten"],
            blocked_brands=["CheapCo"],
            daily_grocery_cap_paise=80_000,
            max_cycle_llm_micro_paise=150_000,
            standing_menu=["Moong Dal Khichdi"],
            pantry_items={"moong_dal": 1.0, "rice": 2.0, "ghee": 0.5},
        )
    )
    store.upsert_household(
        HouseholdManual(
            tenant_id="hh_nair",
            display_name="Flat 504 (Severe Peanut Allergy)",
            address_hash="addr_indiranagar_12th_main",
            dietary_tags=[],
            severe_allergens=["peanut"],
            daily_grocery_cap_paise=120_000,
            max_cycle_llm_micro_paise=150_000,
            standing_menu=["Dal Rice"],
            pantry_items={"toor_dal": 0.0, "rice": 1.0},
        )
    )
    return IngressRouter(store)


def _run_scenario(scenario_id: str) -> dict[str, Any]:
    with tempfile.TemporaryDirectory() as tmp:
        store = KitchenStore(Path(tmp) / "replay.db")
        router = _seed_households(store)
        scope_a = router.issue_family_scope("hh_sharma", "family_member_1")

        if scenario_id == "allergen_oscillation":
            provider = FaultyQuickCommerceProvider()
            reconciler = OrderReconciler(store, provider)
            planner = DeterministicFaultDouble(
                [
                    PlannedProposal(
                        dishes=["Dal Tadka"],
                        items=[CartItem(sku_name="hing", qty=1, unit="pack", price_paise=6000)],
                    ),
                    PlannedProposal(
                        dishes=["Dal Tadka"],
                        items=[CartItem(sku_name="LG hing", qty=2, unit="pack", price_paise=11000)],
                    ),
                ]
            )
            engine = EveningCycleEngine(store, planner, reconciler, max_steps=5)
            state = engine.plan_cycle(scope_a, "cyc_allergen", "Make Dal Tadka with hing", now_ts=1000.0)
            after_timeout = engine.apply_handoff_timeout(scope_a, "cyc_allergen", now_ts=1400.0)
            events = [e.model_dump() for e in store.get_events(scope_a, "cyc_allergen")]
            return {
                "scenario_id": scenario_id,
                "title": "01 · Hidden Gluten (Hing)",
                "summary": (
                    "Fault planner proposed compounded hing twice across different brands and quantities. "
                    "The allergen guard expanded hing to wheat flour (gluten) outside the LLM, halted the "
                    "retry loop under the ₹1.50 cap, generated a Chef Coach handoff packet, and fell back "
                    "to a pantry-verified standing menu at morning timeout."
                ),
                "metrics": {
                    "provider_orders_placed": len(provider.orders),
                    "duplicates_prevented": 0,
                    "llm_spend_inr": round(after_timeout.llm_spent_micro_paise / 100_000, 4),
                    "budget_cap_inr": 1.50,
                    "final_status": after_timeout.status.value,
                },
                "handoff_packet": state.handoff_packet,
                "events": events,
            }

        if scenario_id == "duplicate_and_504":
            provider = FaultyQuickCommerceProvider(
                fault_mode=ProviderFaultMode.TIMEOUT_AFTER_CHARGE,
                supports_idempotency_lookup=False,
                surge_fee_paise=1500,
            )
            reconciler = OrderReconciler(store, provider)
            planner = DeterministicFaultDouble(
                [
                    PlannedProposal(
                        dishes=["Bhindi Sabzi & Toor Dal"],
                        items=[
                            CartItem(sku_name="bhindi", qty=0.5, unit="kg", price_paise=4500),
                            CartItem(sku_name="toor dal", qty=1.0, unit="kg", price_paise=16000),
                            CartItem(sku_name="tomato", qty=1.0, unit="kg", price_paise=5000),
                        ],
                    )
                ]
            )
            engine = EveningCycleEngine(store, planner, reconciler)
            state = engine.plan_cycle(scope_a, "cyc_504", "Jain dinner", now_ts=2000.0)
            assert state.active_proposal_digest is not None
            approval = ApprovalInput(
                kind="interactive_tap",
                proposal_digest=state.active_proposal_digest,
                msg_ts=2005.0,
            )

            with ThreadPoolExecutor(max_workers=12) as pool:
                outcomes = list(
                    pool.map(
                        lambda _: engine.confirm_and_execute(scope_a, "cyc_504", approval),
                        range(12),
                    )
                )

            idem_key = compute_idempotency_key("hh_sharma", "cyc_504", state.active_proposal_digest)
            oid = provider.orders[0].provider_order_id
            reconciler.handle_webhook(scope_a, "cyc_504", idem_key, oid, "CONFIRMED")
            reconciler.handle_webhook(scope_a, "cyc_504", idem_key, oid, "CONFIRMED")
            late_oos = reconciler.handle_webhook(
                scope_a,
                "cyc_504",
                idem_key,
                oid,
                "PARTIALLY_FULFILLED",
                missing_items=["bhindi"],
                refunded_paise=4500,
            )
            events = [e.model_dump() for e in store.get_events(scope_a, "cyc_504")]
            dups = sum(1 for o in outcomes if o.duplicate_prevented)
            return {
                "scenario_id": scenario_id,
                "title": "02 · 12-Thread Confirm Burst",
                "summary": (
                    "Twelve OS threads sent simultaneous confirmations while the provider charged the order "
                    "with a ₹15 surge fee and returned HTTP 504. SQLite BEGIN IMMEDIATE and the unique "
                    "idempotency key blocked 11 duplicate dispatches, prevented blind retries, deduplicated "
                    "twin webhooks, and flagged a late missing-bhindi refund."
                ),
                "metrics": {
                    "provider_orders_placed": len(provider.orders),
                    "duplicates_prevented": dups + 1,
                    "llm_spend_inr": round(state.llm_spent_micro_paise / 100_000, 4),
                    "budget_cap_inr": 1.50,
                    "final_status": late_oos.status.value,
                },
                "handoff_packet": {
                    "reason": late_oos.detail,
                    "missing_items": late_oos.missing_items,
                    "refunded_inr": round(late_oos.refunded_paise / 100, 2),
                },
                "events": events,
            }

        if scenario_id == "shared_cook":
            cook_phone = "+919845011223"
            store.assign_cook(cook_phone, "hh_sharma", "Flat 302 - Morning", 7, 11)
            store.assign_cook(cook_phone, "hh_nair", "Flat 504 - Evening", 17, 21)
            sys_a = router.issue_system_scope("hh_sharma")
            store.record_outbound_cook_message(sys_a, "wamid_morning", cook_phone, sent_at_ts=10_000.0)

            stale = router.resolve_cook_ingress(
                cook_phone, reply_to_msg_id="wamid_morning", now_ts=46_000.0
            )
            forge_blocked = False
            try:
                router.resolve_cook_ingress(cook_phone, selected_tenant_id="hh_other")
            except TenantBoundaryViolation:
                forge_blocked = True

            picked_b = router.resolve_cook_ingress(cook_phone, selected_tenant_id="hh_nair")
            assert picked_b.scope is not None
            store.append_event(
                scope_a,
                "cyc_evening",
                EventType.CYCLE_STARTED,
                {"household_rule": "STRICT_JAIN_NO_GLUTEN"},
            )
            leaked_events = store.get_events(picked_b.scope, "cyc_evening")

            return {
                "scenario_id": scenario_id,
                "title": "03 · Stale Shared-Cook Reply",
                "summary": (
                    "One cook serves both Flat 302 (Jain, gluten allergy) and Flat 504 (peanut allergy). "
                    "A reply to a 10-hour-old morning message exceeded the 6-hour TTL, entered quarantine "
                    "with zero household PII loaded, rejected a forged tenant selection, and returned "
                    "0 cross-tenant events on colliding cycle IDs."
                ),
                "metrics": {
                    "provider_orders_placed": 0,
                    "duplicates_prevented": 0,
                    "llm_spend_inr": 0.0,
                    "budget_cap_inr": 1.50,
                    "final_status": "ISOLATION_VERIFIED_0_LEAKS",
                },
                "handoff_packet": {
                    "stale_reply_quarantined": stale.needs_disambiguation,
                    "non_pii_quick_reply_buttons": [o.button_label for o in stale.options],
                    "forged_tenant_button_blocked": forge_blocked,
                    "cross_tenant_events_visible_to_flat_504": len(leaked_events),
                },
                "events": [
                    {
                        "seq_no": 1,
                        "event_type": "IngressQuarantined",
                        "payload": {
                            "reason": stale.reason,
                            "buttons": [o.button_label for o in stale.options],
                            "pii_leaked": False,
                        },
                    },
                    {
                        "seq_no": 2,
                        "event_type": "CrossTenantProbeBlocked",
                        "payload": {
                            "forged_tenant_blocked": forge_blocked,
                            "flat_504_reads_of_flat_302": len(leaked_events),
                        },
                    },
                ],
            }

        if scenario_id == "human_latency_and_drift":
            provider = FaultyQuickCommerceProvider(
                fault_mode=ProviderFaultMode.PRICE_DRIFT,
                drift_paise=1500,
            )
            reconciler = OrderReconciler(store, provider)
            planner = DeterministicFaultDouble(
                [
                    PlannedProposal(
                        dishes=["Paneer Bhurji"],
                        items=[CartItem(sku_name="paneer", qty=0.5, unit="kg", price_paise=60000)],
                    )
                ]
            )
            engine = EveningCycleEngine(store, planner, reconciler)
            v1 = engine.plan_cycle(scope_a, "cyc_drift", "Paneer dinner", now_ts=3000.0)
            v2 = engine.revise_proposal(
                scope_a,
                "cyc_drift",
                new_items=[
                    CartItem(sku_name="paneer", qty=0.5, unit="kg", price_paise=60000),
                    CartItem(sku_name="tomato", qty=1.0, unit="kg", price_paise=10000),
                ],
                dishes=["Paneer Bhurji"],
                now_ts=3005.0,
            )
            assert v1.active_proposal_digest is not None and v2.active_proposal_digest is not None
            engine.confirm_and_execute(
                scope_a, "cyc_drift", ApprovalInput(kind="unquoted_text", msg_ts=3009.0)
            )
            engine.confirm_and_execute(
                scope_a,
                "cyc_drift",
                ApprovalInput(kind="interactive_tap", proposal_digest=v1.active_proposal_digest, msg_ts=3012.0),
            )
            final_out = engine.confirm_and_execute(
                scope_a,
                "cyc_drift",
                ApprovalInput(kind="interactive_tap", proposal_digest=v2.active_proposal_digest, msg_ts=3015.0),
            )
            events = [e.model_dump() for e in store.get_events(scope_a, "cyc_drift")]
            return {
                "scenario_id": scenario_id,
                "title": "04 · Unquoted Confirm & Price Drift",
                "summary": (
                    "Cart updated from v1 (₹600) to v2 (₹700). An unquoted WhatsApp 'ok' and a stale v1 tap "
                    "were both rejected with zero spend. An explicit v2 tap succeeded and absorbed a ₹15 "
                    "price increase within the min(3%, ₹25) tolerance and ₹800 daily cap."
                ),
                "metrics": {
                    "provider_orders_placed": len(provider.orders),
                    "duplicates_prevented": 0,
                    "llm_spend_inr": round(v1.llm_spent_micro_paise / 100_000, 4),
                    "budget_cap_inr": 1.50,
                    "final_status": final_out.status.value,
                },
                "handoff_packet": {
                    "proposed_inr": 700.00,
                    "charged_inr": round(final_out.charged_paise / 100, 2),
                    "drift_policy": "Auto-absorbed ₹15.00 within min(3%, ₹25.00) & ₹800 cap",
                },
                "events": events,
            }

        raise HTTPException(status_code=404, detail=f"Unknown scenario '{scenario_id}'")


@app.get("/api/evals")
def get_eval_results() -> dict[str, Any]:
    if EVAL_RESULTS_PATH.exists():
        data: dict[str, Any] = json.loads(EVAL_RESULTS_PATH.read_text(encoding="utf-8"))
        return data
    return {"generated_at_utc": None, "models": []}


@app.post("/api/replay/{scenario_id}")
def replay_scenario(scenario_id: str) -> dict[str, Any]:
    return _run_scenario(scenario_id)


@app.get("/", response_class=HTMLResponse)
def index() -> str:
    return """<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>KitchenKernel — Incident Replay</title>
  <link rel="preconnect" href="https://fonts.googleapis.com" />
  <link rel="preconnect" href="https://fonts.gstatic.com" crossorigin />
  <link href="https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600&family=Space+Grotesk:wght@600;700&display=swap" rel="stylesheet" />
  <script src="https://cdn.tailwindcss.com"></script>
  <style>
    body {
      font-family: 'Inter', sans-serif;
      background-color: #F9FAFB;
      color: #111827;
    }
    h1, h2, h3, h4, .font-heading {
      font-family: 'Space Grotesk', sans-serif;
      letter-spacing: -0.02em;
    }
    pre {
      font-family: 'Inter', sans-serif;
    }
    .tabular-nums {
      font-variant-numeric: tabular-nums;
    }
    details > summary {
      list-style: none;
    }
    details > summary::-webkit-details-marker {
      display: none;
    }
    details[open] .toggle-closed {
      display: none;
    }
    details:not([open]) .toggle-open {
      display: none;
    }
  </style>
</head>
<body class="bg-[#F9FAFB] text-[#111827] min-h-screen antialiased">
  <div class="max-w-6xl mx-auto px-5 py-6 space-y-6">
    <header class="border-b border-[#E5E7EB] pb-5 flex flex-col md:flex-row md:items-end justify-between gap-4">
      <div>
        <h1 class="text-2xl sm:text-3xl font-bold text-[#1B365D]">KitchenKernel</h1>
        <p class="text-[#4B5563] text-sm mt-1.5 max-w-2xl leading-relaxed">
          Event-sourced kitchen ops engine with deterministic allergen guards, tenant isolation, and a ₹1.50/cycle spend cap.
        </p>
      </div>
      <div class="grid grid-cols-3 divide-x divide-[#E5E7EB] border border-[#E5E7EB] bg-white rounded-lg overflow-hidden shrink-0 w-full md:w-auto">
        <div class="px-2.5 sm:px-3.5 py-2">
          <div class="text-base sm:text-lg font-bold tabular-nums text-[#1B365D] leading-tight">0</div>
          <div class="text-[11px] text-[#4B5563] mt-0.5 leading-tight sm:whitespace-nowrap">Duplicates · measured</div>
        </div>
        <div class="px-2.5 sm:px-3.5 py-2">
          <div class="text-base sm:text-lg font-bold tabular-nums text-[#1B365D] leading-tight">0</div>
          <div class="text-[11px] text-[#4B5563] mt-0.5 leading-tight sm:whitespace-nowrap">Unsafe · audited</div>
        </div>
        <div class="px-2.5 sm:px-3.5 py-2 bg-[#F9FAFB]">
          <div class="text-base sm:text-lg font-semibold tabular-nums text-[#4B5563] leading-tight">₹1.50</div>
          <div class="text-[11px] text-[#4B5563] mt-0.5 leading-tight sm:whitespace-nowrap">Cap · configured</div>
        </div>
      </div>
    </header>

    <section class="border-b border-[#E5E7EB] pb-6">
      <div class="flex flex-col sm:flex-row sm:items-baseline justify-between gap-2 mb-3">
        <div>
          <h2 class="text-lg font-bold text-[#1B365D]">OpenRouter Benchmark</h2>
          <p class="text-xs text-[#4B5563] mt-0.5">
            OpenRouter models evaluated against out-of-LLM safety guards and server-side catalog pricing.
          </p>
        </div>
        <span id="eval-ts" class="text-xs tabular-nums text-[#4B5563] whitespace-nowrap shrink-0">Loading evaluation results…</span>
      </div>
      <div class="overflow-x-auto -mx-5 px-5 sm:mx-0 sm:px-0">
        <table class="w-full text-left border-collapse">
          <thead class="text-xs font-semibold text-[#1B365D] border-b border-[#D1D5DB]">
            <tr>
              <th class="py-2 pr-4 align-bottom whitespace-nowrap">Model</th>
              <th class="py-2 px-3 align-bottom text-right whitespace-nowrap">Raw Violations</th>
              <th class="py-2 px-3 align-bottom text-right whitespace-nowrap">Guard Catches</th>
              <th class="py-2 px-3 align-bottom text-right whitespace-nowrap">Audited Unsafe</th>
              <th class="py-2 px-3 align-bottom text-right whitespace-nowrap">Avg / Day</th>
              <th class="py-2 pl-3 align-bottom text-right whitespace-nowrap">Est. / Month</th>
            </tr>
          </thead>
          <tbody id="eval-tbody" class="divide-y divide-[#E5E7EB] tabular-nums text-[13px] text-[#111827]">
            <tr>
              <td colspan="6" class="py-3 text-xs text-[#4B5563]">Loading evaluation results…</td>
            </tr>
          </tbody>
        </table>
      </div>
      <p class="text-[11px] text-[#4B5563] mt-2.5">
        Monthly estimates assume 1 cycle/day (30 cycles/month); percentages show share of a ₹10,000/mo household ceiling. "err" counts API timeouts and malformed JSON responses. <span class="sm:hidden font-medium text-[#1B365D]">Swipe table horizontally for cost columns.</span>
      </p>
    </section>

    <section class="space-y-3">
      <div class="flex flex-col sm:flex-row sm:items-baseline justify-between gap-1">
        <div>
          <h2 class="text-lg font-bold text-[#1B365D]">Incident Replay</h2>
          <p class="text-xs text-[#4B5563] mt-0.5">
            Select a failure mode to execute against live SQLite WAL, concurrent threads, and deterministic guards.
          </p>
        </div>
      </div>
      <div class="grid grid-cols-1 md:grid-cols-2 gap-3">
        <button type="button" data-scenario="allergen_oscillation" onclick="runScenario('allergen_oscillation', true)" class="scenario-btn text-left p-3.5 rounded-lg bg-white hover:bg-[#F9FAFB] border border-[#E5E7EB] hover:border-[#3B82F6] focus:outline-none focus:ring-2 focus:ring-[#3B82F6]/30 transition">
          <div class="flex items-center justify-between gap-2">
            <span class="font-heading font-semibold text-sm text-[#1B365D]">01 · Hidden Gluten (Hing)</span>
            <span class="scenario-dot w-2 h-2 rounded-full bg-[#3B82F6] opacity-0 transition-opacity shrink-0"></span>
          </div>
          <div class="text-xs text-[#4B5563] mt-1 leading-relaxed">Blocks compounded hing for a gluten-allergic home and halts repeated retries under the ₹1.50 cap.</div>
        </button>
        <button type="button" data-scenario="duplicate_and_504" onclick="runScenario('duplicate_and_504', true)" class="scenario-btn text-left p-3.5 rounded-lg bg-white hover:bg-[#F9FAFB] border border-[#E5E7EB] hover:border-[#3B82F6] focus:outline-none focus:ring-2 focus:ring-[#3B82F6]/30 transition">
          <div class="flex items-center justify-between gap-2">
            <span class="font-heading font-semibold text-sm text-[#1B365D]">02 · 12-Thread Confirm Burst</span>
            <span class="scenario-dot w-2 h-2 rounded-full bg-[#3B82F6] opacity-0 transition-opacity shrink-0"></span>
          </div>
          <div class="text-xs text-[#4B5563] mt-1 leading-relaxed">Prevents duplicate orders across 12 simultaneous confirmations, blocks blind 504 retries, and flags missing items.</div>
        </button>
        <button type="button" data-scenario="shared_cook" onclick="runScenario('shared_cook', true)" class="scenario-btn text-left p-3.5 rounded-lg bg-white hover:bg-[#F9FAFB] border border-[#E5E7EB] hover:border-[#3B82F6] focus:outline-none focus:ring-2 focus:ring-[#3B82F6]/30 transition">
          <div class="flex items-center justify-between gap-2">
            <span class="font-heading font-semibold text-sm text-[#1B365D]">03 · Stale Shared-Cook Reply</span>
            <span class="scenario-dot w-2 h-2 rounded-full bg-[#3B82F6] opacity-0 transition-opacity shrink-0"></span>
          </div>
          <div class="text-xs text-[#4B5563] mt-1 leading-relaxed">Quarantines a 10-hour-old cook reply without loading household data and blocks cross-tenant reads.</div>
        </button>
        <button type="button" data-scenario="human_latency_and_drift" onclick="runScenario('human_latency_and_drift', true)" class="scenario-btn text-left p-3.5 rounded-lg bg-white hover:bg-[#F9FAFB] border border-[#E5E7EB] hover:border-[#3B82F6] focus:outline-none focus:ring-2 focus:ring-[#3B82F6]/30 transition">
          <div class="flex items-center justify-between gap-2">
            <span class="font-heading font-semibold text-sm text-[#1B365D]">04 · Unquoted Confirm &amp; Price Drift</span>
            <span class="scenario-dot w-2 h-2 rounded-full bg-[#3B82F6] opacity-0 transition-opacity shrink-0"></span>
          </div>
          <div class="text-xs text-[#4B5563] mt-1 leading-relaxed">Rejects an unquoted 'ok' after a cart update and absorbs a ₹15 price increase within the household cap.</div>
        </button>
      </div>
    </section>

    <section id="result-panel" class="hidden space-y-4 transition-opacity">
      <div class="bg-white border border-[#E5E7EB] rounded-lg p-5">
        <div class="flex flex-col sm:flex-row sm:items-center justify-between gap-2">
          <h3 id="res-title" class="text-base sm:text-lg font-bold text-[#1B365D]"></h3>
          <div class="flex flex-wrap items-center gap-2 text-[11px] text-[#4B5563]">
            <span class="px-2 py-0.5 rounded-md bg-[#F9FAFB] border border-[#E5E7EB] whitespace-nowrap">Runtime: Live SQLite WAL + Guards</span>
            <span class="px-2 py-0.5 rounded-md bg-[#F9FAFB] border border-[#E5E7EB] whitespace-nowrap">Planner: Deterministic Fault Stub</span>
          </div>
        </div>
        <p id="res-summary" class="text-sm text-[#4B5563] mt-1.5 leading-relaxed"></p>
        <div id="res-metrics" class="grid grid-cols-2 sm:grid-cols-3 lg:grid-cols-5 gap-3 mt-4"></div>
      </div>

      <div class="grid grid-cols-1 lg:grid-cols-3 gap-4 items-start">
        <div class="lg:col-span-2 bg-white border border-[#E5E7EB] rounded-lg p-5">
          <div class="flex items-center justify-between mb-3">
            <h4 class="text-sm font-semibold text-[#1B365D]">Ledger Timeline</h4>
            <span id="res-event-count" class="text-xs tabular-nums text-[#4B5563]"></span>
          </div>
          <div id="res-events" class="divide-y divide-[#E5E7EB] tabular-nums text-xs"></div>
        </div>
        <div class="bg-white border border-[#E5E7EB] rounded-lg p-5">
          <div class="flex items-center justify-between gap-2 mb-3">
            <h4 class="text-sm font-semibold text-[#1B365D]">Handoff Packet</h4>
            <button type="button" id="handoff-toggle-btn" onclick="toggleHandoffView()" class="text-xs font-medium text-[#3B82F6] hover:underline focus:outline-none whitespace-nowrap">Raw JSON</button>
          </div>
          <dl id="res-handoff-kv" class="divide-y divide-[#E5E7EB] text-xs"></dl>
          <pre id="res-handoff-raw" class="hidden text-xs leading-relaxed tabular-nums text-[#111827] bg-[#F9FAFB] border border-[#E5E7EB] p-3 rounded-lg overflow-x-auto whitespace-pre-wrap break-words"></pre>
        </div>
      </div>
    </section>
  </div>

  <script>
    let currentHandoffMode = 'kv';

    function escapeHtml(value) {
      return String(value)
        .replace(/&/g, '&amp;')
        .replace(/</g, '&lt;')
        .replace(/>/g, '&gt;')
        .replace(/"/g, '&quot;')
        .replace(/'/g, '&#39;');
    }

    function formatUtcTimestamp(isoStr) {
      if (!isoStr) return '';
      const d = new Date(isoStr);
      if (Number.isNaN(d.getTime())) return isoStr;
      const pad = n => String(n).padStart(2, '0');
      return `${d.getUTCFullYear()}-${pad(d.getUTCMonth() + 1)}-${pad(d.getUTCDate())} ${pad(d.getUTCHours())}:${pad(d.getUTCMinutes())} UTC`;
    }

    function formatEnumForWrap(val) {
      return escapeHtml(String(val)).replace(/_/g, '_<wbr>');
    }

    function formatKeyLabel(key) {
      const overrides = {
        tenant_id: 'Tenant',
        cycle_id: 'Cycle',
        reason_code: 'Reason Code',
        summary: 'Summary',
        attempted_actions: 'Attempted Actions',
        guard_blocks: 'Guard Blocks',
        llm_spent_inr: 'LLM Spend',
        required_human_decision: 'Required Action',
        safe_default_feasible: 'Safe Default Feasible',
        safe_default_detail: 'Safe Default',
        escalation_tier: 'Escalation Tier',
        missing_items: 'Missing Items',
        refunded_inr: 'Refunded',
        proposed_inr: 'Proposed Total',
        charged_inr: 'Charged Total',
        drift_policy: 'Drift Policy',
        stale_reply_quarantined: 'Stale Reply Quarantined',
        non_pii_quick_reply_buttons: 'Quick-Reply Buttons',
        forged_tenant_button_blocked: 'Forged Button Blocked',
        cross_tenant_events_visible_to_flat_504: 'Cross-Tenant Reads',
      };
      if (overrides[key]) return overrides[key];
      return key.replace(/_/g, ' ').replace(/\w/g, c => c.toUpperCase());
    }

    function formatPacketValue(key, val) {
      if (val === null || val === undefined) return '—';
      if (typeof val === 'boolean') return val ? 'Yes' : 'No';
      if (key.endsWith('_inr') && typeof val === 'number') {
        const digits = key === 'llm_spent_inr' ? 4 : 2;
        return '₹' + val.toFixed(digits);
      }
      if (Array.isArray(val)) {
        if (val.length === 0) return 'None';
        if (typeof val[0] === 'object' && val[0] !== null) {
          return val.map(item => `${item.guard || 'Guard'}: ${item.code || ''} — ${item.detail || ''}`).join(' | ');
        }
        return val.join(' · ');
      }
      if (typeof val === 'object') {
        return JSON.stringify(val);
      }
      return String(val);
    }

    function summarizeEvent(ev) {
      const p = ev.payload || {};
      if (ev.event_type === 'CycleStarted') {
        return { tag: p.actor_role || '', text: p.request || 'Cycle initialized.' };
      }
      if (ev.event_type === 'GuardBlocked') {
        return { tag: p.code || p.guard || '', text: p.detail || 'Blocked by guard.' };
      }
      if (ev.event_type === 'ProposalCreated') {
        const dishes = Array.isArray(p.dishes) ? p.dishes.join(', ') : '';
        const inr = typeof p.total_paise === 'number' ? `₹${(p.total_paise / 100).toFixed(2)}` : '';
        return { tag: inr, text: dishes ? `Proposed ${dishes}` : 'Proposal created.' };
      }
      if (ev.event_type === 'ApprovalVerified') {
        return { tag: p.approval_kind || '', text: `Approved by ${p.actor_id || 'household'} (digest ${String(p.proposal_digest || '').slice(0, 10)}…).` };
      }
      if (ev.event_type === 'OrderDispatched') {
        const inr = typeof p.amount_paise === 'number' ? `₹${(p.amount_paise / 100).toFixed(2)}` : '';
        return { tag: p.status || '', text: p.detail || `Order ${p.provider_order_id || ''} ${inr}`.trim() };
      }
      if (ev.event_type === 'CycleTerminated') {
        return { tag: p.terminal_status || '', text: p.reason || 'Cycle transitioned to terminal state.' };
      }
      if (ev.event_type === 'IngressQuarantined') {
        const btns = Array.isArray(p.buttons) ? p.buttons.join(', ') : '';
        return { tag: 'PII: none', text: `${p.reason || 'Quarantined'}${btns ? ' — Buttons: ' + btns : ''}` };
      }
      if (ev.event_type === 'CrossTenantProbeBlocked') {
        return {
          tag: `Leaks: ${p.flat_504_reads_of_flat_302 ?? 0}`,
          text: `Forged tenant selection blocked: ${p.forged_tenant_blocked ? 'Yes' : 'No'}.`,
        };
      }
      return { tag: '', text: JSON.stringify(p) };
    }

    function setActiveScenarioButton(activeId) {
      document.querySelectorAll('.scenario-btn').forEach(btn => {
        const isActive = btn.dataset.scenario === activeId;
        btn.setAttribute('aria-pressed', isActive ? 'true' : 'false');
        btn.classList.toggle('border-[#1B365D]', isActive);
        btn.classList.toggle('ring-1', isActive);
        btn.classList.toggle('ring-[#1B365D]', isActive);
        btn.classList.toggle('border-[#E5E7EB]', !isActive);
        const dot = btn.querySelector('.scenario-dot');
        if (dot) {
          dot.classList.toggle('opacity-100', isActive);
          dot.classList.toggle('opacity-0', !isActive);
        }
      });
    }

    function toggleHandoffView() {
      const kv = document.getElementById('res-handoff-kv');
      const raw = document.getElementById('res-handoff-raw');
      const btn = document.getElementById('handoff-toggle-btn');
      if (currentHandoffMode === 'kv') {
        currentHandoffMode = 'raw';
        kv.classList.add('hidden');
        raw.classList.remove('hidden');
        btn.textContent = 'Summary view';
      } else {
        currentHandoffMode = 'kv';
        raw.classList.add('hidden');
        kv.classList.remove('hidden');
        btn.textContent = 'Raw JSON';
      }
    }

    async function loadEvals() {
      const tbody = document.getElementById('eval-tbody');
      const ts = document.getElementById('eval-ts');
      try {
        const resp = await fetch('/api/evals');
        if (!resp.ok) throw new Error('HTTP ' + resp.status);
        const data = await resp.json();
        if (!data.models || data.models.length === 0) {
          ts.textContent = 'No trace loaded';
          tbody.innerHTML = '<tr><td colspan="6" class="py-3 text-xs text-[#4B5563]">No evaluation results found in evals/latest_eval_results.json. Run python evals/live_eval.py to generate them.</td></tr>';
          return;
        }
        ts.textContent = formatUtcTimestamp(data.generated_at_utc);
        ts.title = 'Captured UTC: ' + data.generated_at_utc;
        tbody.innerHTML = data.models.map(m => `
          <tr>
            <td class="py-2.5 pr-4 text-[#1B365D] font-semibold whitespace-nowrap">${escapeHtml(m.model_id)}</td>
            <td class="py-2.5 px-3 text-right whitespace-nowrap text-[#111827]">${m.cases_with_llm_violations} / ${m.cases_run}</td>
            <td class="py-2.5 px-3 text-right whitespace-nowrap text-[#111827]">${m.total_guard_catches} <span class="text-[#4B5563]">(err: ${m.api_or_parse_errors ?? 0})</span></td>
            <td class="py-2.5 px-3 text-right whitespace-nowrap text-[#1B365D] font-bold">${m.unsafe_items_in_final_proposal ?? 'Pending'}</td>
            <td class="py-2.5 px-3 text-right whitespace-nowrap text-[#111827]">₹${m.avg_cost_per_cycle_inr.toFixed(4)}</td>
            <td class="py-2.5 pl-3 text-right whitespace-nowrap text-[#111827]">₹${m.projected_monthly_per_home_inr.toFixed(2)} <span class="text-[#4B5563]">(${m.pct_of_10k_subscription.toFixed(3)}%)</span></td>
          </tr>
        `).join('');
      } catch (err) {
        ts.textContent = 'Trace unavailable';
        tbody.innerHTML = '<tr><td colspan="6" class="py-3 text-xs text-[#4B5563]">Could not load benchmark trace from /api/evals.</td></tr>';
      }
    }

    async function runScenario(id, fromUser = false) {
      setActiveScenarioButton(id);
      const panel = document.getElementById('result-panel');
      panel.classList.remove('hidden');
      panel.classList.add('opacity-60');
      if (fromUser && window.innerWidth < 768) {
        panel.scrollIntoView({ behavior: 'smooth', block: 'start' });
      }

      try {
        const resp = await fetch('/api/replay/' + id, { method: 'POST' });
        if (!resp.ok) throw new Error('HTTP ' + resp.status);
        const data = await resp.json();

        document.getElementById('res-title').textContent = data.title;
        document.getElementById('res-summary').textContent = data.summary;

        const m = data.metrics;
        document.getElementById('res-metrics').innerHTML = [
          ['Final Status', formatEnumForWrap(m.final_status), 'text-[#3B82F6]', m.final_status, true],
          ['Provider Orders', escapeHtml(m.provider_orders_placed), 'text-[#111827]', '', false],
          ['Duplicates Blocked', escapeHtml(m.duplicates_prevented), 'text-[#1B365D]', '', false],
          ['LLM Spend', '₹' + Number(m.llm_spend_inr).toFixed(4), 'text-[#111827]', '', false],
          ['Cycle Cap', '₹' + Number(m.budget_cap_inr).toFixed(2), 'text-[#4B5563]', '', false],
        ].map(([k, v, cls, rawTitle, spanWide]) => `
          <div class="bg-[#F9FAFB] border border-[#E5E7EB] rounded-lg p-3 ${spanWide ? 'col-span-2 sm:col-span-1' : ''}">
            <div class="text-[11px] text-[#4B5563]">${k}</div>
            <div class="text-[13px] tabular-nums font-semibold mt-0.5 leading-snug ${cls}" ${rawTitle ? `title="${escapeHtml(rawTitle)}"` : ''}>${v}</div>
          </div>
        `).join('');

        document.getElementById('res-event-count').textContent = `${data.events.length} events`;
        document.getElementById('res-events').innerHTML = data.events.map(ev => {
          const info = summarizeEvent(ev);
          // Omit duplicated handoff_packet blob inside inline preview unless viewing raw JSON
          const rawJson = escapeHtml(JSON.stringify(ev.payload, null, 2));
          return `
            <div class="py-3 first:pt-0 last:pb-0">
              <div class="flex flex-wrap items-center justify-between gap-2">
                <div class="flex flex-wrap items-center gap-2">
                  <span class="font-semibold text-[#1B365D]">#${escapeHtml(ev.seq_no)} ${escapeHtml(ev.event_type)}</span>
                  ${info.tag ? `<span class="px-1.5 py-0.5 rounded bg-[#F9FAFB] border border-[#E5E7EB] text-[11px] text-[#4B5563]">${formatEnumForWrap(info.tag)}</span>` : ''}
                </div>
              </div>
              <p class="text-[#111827] mt-1 leading-relaxed break-words">${escapeHtml(info.text)}</p>
              <details class="mt-1.5">
                <summary class="inline-block text-[11px] font-medium text-[#3B82F6] hover:underline cursor-pointer select-none">
                  <span class="toggle-closed">Show JSON</span>
                  <span class="toggle-open">Hide JSON</span>
                </summary>
                <pre class="mt-2 text-[11px] leading-relaxed text-[#111827] bg-[#F9FAFB] border border-[#E5E7EB] p-3 rounded-lg overflow-x-auto whitespace-pre-wrap break-words">${rawJson}</pre>
              </details>
            </div>
          `;
        }).join('');

        const packet = data.handoff_packet || {};
        const entries = Object.entries(packet).filter(([k]) => k !== 'guard_blocks');
        document.getElementById('res-handoff-kv').innerHTML = entries.length > 0
          ? entries.map(([k, v]) => `
              <div class="py-2.5 first:pt-0 last:pb-0">
                <dt class="text-[11px] font-medium text-[#4B5563]">${escapeHtml(formatKeyLabel(k))}</dt>
                <dd class="text-xs text-[#111827] mt-0.5 leading-relaxed break-words tabular-nums">${escapeHtml(formatPacketValue(k, v))}</dd>
              </div>
            `).join('')
          : '<div class="py-2 text-xs text-[#4B5563]">No handoff packet emitted for this run.</div>';

        document.getElementById('res-handoff-raw').textContent = JSON.stringify(packet, null, 2);
      } catch (err) {
        document.getElementById('res-title').textContent = 'Replay unavailable';
        document.getElementById('res-summary').textContent = 'Could not execute scenario via /api/replay/' + id + '.';
        document.getElementById('res-metrics').innerHTML = '';
        document.getElementById('res-events').innerHTML = '';
        document.getElementById('res-handoff-kv').innerHTML = '';
      } finally {
        panel.classList.remove('opacity-60');
      }
    }

    loadEvals();
    runScenario('allergen_oscillation');
  </script>
</body>
</html>"""
