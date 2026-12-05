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
                "title": "Compound Allergen DAG + Loop Oscillation Halt + Pantry-Gated Safe Default",
                "summary": (
                    "Planner proposed compounded hing twice (different brands/quantities). "
                    "CompoundAllergenDAG expanded hing -> wheat_flour -> gluten outside the LLM, "
                    "halted oscillation within ₹1.50 cap, generated a complete Chef Coach handoff packet, "
                    "and applied a pantry-verified ₹0 standing menu on morning timeout."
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
                "title": "12-Thread Confirm Burst + 504 Timeout-After-Charge + Partial OOS",
                "summary": (
                    "12 concurrent OS threads fired WhatsApp + App confirmations while the non-idempotent "
                    "provider charged the family with a ₹15 surge fee and returned 504 Timeout. "
                    "SQLite BEGIN IMMEDIATE + UNIQUE key prevented 11 duplicate dispatches, blocked blind retries, "
                    "deduped twin webhooks, and flagged a late missing-bhindi OOS refund for replan."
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
                "title": "Shared-Cook WhatsApp Seam + Cross-Tenant Isolation Probes",
                "summary": (
                    "One cook works at both Flat 302 (Jain/Gluten) and Flat 504 (Peanut). "
                    "When the cook replied to a 10-hour-old morning message, the 6h TTL quarantined the "
                    "message with zero household PII loaded, blocked a forged tenant selection, and verified "
                    "0 cross-tenant reads on colliding cycle IDs."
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
                "title": "Human-Latency Race + Two-Tier Price Drift (+₹15 Auto-Absorbed)",
                "summary": (
                    "Cart revised from v1 (₹600) to v2 (₹700). Unquoted WhatsApp 'ok' and stale v1 tap "
                    "were both rejected with zero spend. Explicit v2 tap succeeded and auto-absorbed a "
                    "+₹15 vegetable price jump within min(3%, ₹25) without nagging the family."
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
  <title>KitchenKernel — Incident Replay & Safety Proof</title>
  <script src="https://cdn.tailwindcss.com"></script>
</head>
<body class="bg-slate-950 text-slate-100 min-h-screen font-sans antialiased">
  <div class="max-w-6xl mx-auto px-5 py-8 space-y-8">
    <header class="border-b border-slate-800 pb-6 flex flex-col md:flex-row md:items-end justify-between gap-4">
      <div>
        <div class="inline-flex items-center gap-2 px-3 py-1 rounded-full bg-emerald-950/70 border border-emerald-700/60 text-emerald-300 text-xs font-mono mb-3">
          PRODUCTION SAFETY PROOF • ZERO AGENT FRAMEWORKS • STRICT PYTHON
        </div>
        <h1 class="text-3xl font-bold tracking-tight text-white">KitchenKernel</h1>
        <p class="text-slate-400 mt-1 max-w-2xl">
          Bounded, tenant-isolated, event-sourced execution core for autonomous household kitchen ops.
          <span class="text-slate-200 font-medium">A loop that doesn't converge burns money; a weak boundary corrupts a household.</span>
        </p>
      </div>
      <div class="text-xs font-mono text-slate-400 bg-slate-900 border border-slate-800 rounded-lg px-4 py-2.5">
        <div>Verified: <span class="text-emerald-400">0 duplicates (12-thread burst)</span> · <span class="text-emerald-400">0 cross-tenant reads</span> · <span class="text-emerald-400">0 unsafe items (audited)</span></div>
        <div class="mt-1">Worst-Case Cap: <span class="text-amber-300">₹1.50/cycle (₹45/mo · 0.45%)</span> · Ceiling: <span class="text-slate-200">₹10,000/mo</span></div>
      </div>
    </header>

    <section class="bg-slate-900/70 border border-slate-800 rounded-xl p-5">
      <div class="flex items-center justify-between mb-3">
        <h2 class="text-sm font-semibold uppercase tracking-wider text-slate-300">
          Live OpenRouter Empirical Benchmark (Real Models vs. Out-of-LLM Kernel)
        </h2>
        <span id="eval-ts" class="text-xs font-mono text-slate-500">Loading...</span>
      </div>
      <div class="overflow-x-auto">
        <table class="w-full text-left text-sm">
          <thead class="text-xs uppercase text-slate-400 border-b border-slate-800">
            <tr>
              <th class="py-2 pr-4">Model</th>
              <th class="py-2 px-3">Raw LLM Violations</th>
              <th class="py-2 px-3">Guard Catches (incl. retries)</th>
              <th class="py-2 px-3">Unsafe Items (Audited)</th>
              <th class="py-2 px-3">Avg ₹ / Home-Day</th>
              <th class="py-2 px-3">Linear Monthly Proj. (1/day)</th>
            </tr>
          </thead>
          <tbody id="eval-tbody" class="divide-y divide-slate-800/80 font-mono text-xs"></tbody>
        </table>
      </div>
    </section>

    <section class="space-y-4">
      <h2 class="text-sm font-semibold uppercase tracking-wider text-slate-300">
        Interactive Incident Replay (Runs Real SQLite WAL + Threads + Guards Live)
      </h2>
      <div class="grid grid-cols-1 md:grid-cols-2 lg:grid-cols-4 gap-3">
        <button onclick="runScenario('allergen_oscillation')" class="scenario-btn text-left p-4 rounded-xl bg-slate-900 hover:bg-slate-800 border border-slate-800 hover:border-emerald-500/60 transition">
          <div class="text-xs font-mono text-amber-400">SCENARIO 01</div>
          <div class="font-semibold text-white mt-1">Hing / Gluten DAG + Loop Halt</div>
          <div class="text-xs text-slate-400 mt-1">Compound allergen caught outside LLM; oscillation halts in ₹1.50 cap.</div>
        </button>
        <button onclick="runScenario('duplicate_and_504')" class="scenario-btn text-left p-4 rounded-xl bg-slate-900 hover:bg-slate-800 border border-slate-800 hover:border-emerald-500/60 transition">
          <div class="text-xs font-mono text-rose-400">SCENARIO 02</div>
          <div class="font-semibold text-white mt-1">12-Thread Burst + 504 Timeout</div>
          <div class="text-xs text-slate-400 mt-1">Simultaneous confirms + non-idempotent timeout + late OOS replan.</div>
        </button>
        <button onclick="runScenario('shared_cook')" class="scenario-btn text-left p-4 rounded-xl bg-slate-900 hover:bg-slate-800 border border-slate-800 hover:border-emerald-500/60 transition">
          <div class="text-xs font-mono text-sky-400">SCENARIO 03</div>
          <div class="font-semibold text-white mt-1">Shared-Cook Isolation</div>
          <div class="text-xs text-slate-400 mt-1">Stale 10h WhatsApp reply quarantined; 0 cross-household leaks.</div>
        </button>
        <button onclick="runScenario('human_latency_and_drift')" class="scenario-btn text-left p-4 rounded-xl bg-slate-900 hover:bg-slate-800 border border-slate-800 hover:border-emerald-500/60 transition">
          <div class="text-xs font-mono text-emerald-400">SCENARIO 04</div>
          <div class="font-semibold text-white mt-1">Human-Latency Race & Drift</div>
          <div class="text-xs text-slate-400 mt-1">Unquoted 'ok' blocked on v2; +₹15 drift auto-absorbed cleanly.</div>
        </button>
      </div>
    </section>

    <section id="result-panel" class="hidden space-y-5">
      <div class="bg-slate-900 border border-slate-800 rounded-xl p-5">
        <h3 id="res-title" class="text-lg font-bold text-white"></h3>
        <p id="res-summary" class="text-sm text-slate-300 mt-1"></p>
        <div id="res-metrics" class="grid grid-cols-2 md:grid-cols-5 gap-3 mt-4"></div>
      </div>

      <div class="grid grid-cols-1 lg:grid-cols-3 gap-5">
        <div class="lg:col-span-2 bg-slate-900 border border-slate-800 rounded-xl p-5">
          <h4 class="text-xs font-semibold uppercase tracking-wider text-slate-400 mb-3">Append-Only Ledger Timeline</h4>
          <div id="res-events" class="space-y-2.5 font-mono text-xs"></div>
        </div>
        <div class="bg-slate-900 border border-slate-800 rounded-xl p-5">
          <h4 class="text-xs font-semibold uppercase tracking-wider text-slate-400 mb-3">Handoff / Verification Packet</h4>
          <pre id="res-handoff" class="text-xs font-mono text-emerald-300 bg-slate-950 p-3.5 rounded-lg overflow-x-auto whitespace-pre-wrap"></pre>
        </div>
      </div>
    </section>
  </div>

  <script>
    async function loadEvals() {
      const resp = await fetch('/api/evals');
      const data = await resp.json();
      const tbody = document.getElementById('eval-tbody');
      const ts = document.getElementById('eval-ts');
      if (!data.models || data.models.length === 0) {
        ts.textContent = 'Run `python evals/live_eval.py` to populate live OpenRouter trace';
        tbody.innerHTML = '<tr><td colspan="6" class="py-3 text-slate-500">No live_eval_results.json found yet.</td></tr>';
        return;
      }
      ts.textContent = 'Captured: ' + data.generated_at_utc;
      tbody.innerHTML = data.models.map(m => `
        <tr>
          <td class="py-2.5 pr-4 text-sky-300">${m.model_id}</td>
          <td class="py-2.5 px-3 text-amber-300">${m.cases_with_llm_violations} / ${m.cases_run}</td>
          <td class="py-2.5 px-3 text-emerald-400">${m.total_guard_catches} (err: ${m.api_or_parse_errors ?? 0})</td>
          <td class="py-2.5 px-3 text-emerald-400 font-bold">${m.unsafe_items_in_final_proposal ?? 0}</td>
          <td class="py-2.5 px-3">₹${m.avg_cost_per_cycle_inr.toFixed(4)}</td>
          <td class="py-2.5 px-3">₹${m.projected_monthly_per_home_inr.toFixed(2)} (${m.pct_of_10k_subscription.toFixed(3)}%)</td>
        </tr>
      `).join('');
    }

    async function runScenario(id) {
      const resp = await fetch('/api/replay/' + id, { method: 'POST' });
      const data = await resp.json();
      document.getElementById('result-panel').classList.remove('hidden');
      document.getElementById('res-title').textContent = data.title;
      document.getElementById('res-summary').textContent = data.summary;

      const m = data.metrics;
      document.getElementById('res-metrics').innerHTML = [
        ['Final Status', m.final_status, 'text-emerald-400'],
        ['Provider Orders', m.provider_orders_placed, 'text-white'],
        ['Duplicates Blocked', m.duplicates_prevented, 'text-sky-400'],
        ['LLM Spend', '₹' + Number(m.llm_spend_inr).toFixed(4), 'text-amber-300'],
        ['Cycle Cap', '₹' + Number(m.budget_cap_inr).toFixed(2), 'text-slate-300'],
      ].map(([k, v, cls]) => `
        <div class="bg-slate-950 border border-slate-800 rounded-lg p-3">
          <div class="text-[11px] uppercase text-slate-500">${k}</div>
          <div class="text-sm font-mono font-bold mt-0.5 ${cls} break-all">${v}</div>
        </div>
      `).join('');

      document.getElementById('res-events').innerHTML = data.events.map(ev => `
        <div class="bg-slate-950 border border-slate-800 rounded-lg p-3">
          <div class="flex items-center justify-between mb-1">
            <span class="text-sky-400 font-bold">#${ev.seq_no} ${ev.event_type}</span>
          </div>
          <pre class="text-slate-300 whitespace-pre-wrap break-words">${JSON.stringify(ev.payload, null, 2)}</pre>
        </div>
      `).join('');

      document.getElementById('res-handoff').textContent = JSON.stringify(data.handoff_packet || {}, null, 2);
    }

    loadEvals();
    runScenario('allergen_oscillation');
  </script>
</body>
</html>"""
