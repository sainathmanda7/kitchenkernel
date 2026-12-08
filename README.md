# KitchenKernel

Deterministic Python execution core with a FastAPI incident-replay interface for autonomous household meal planning and grocery ordering. Built without agent orchestration frameworks (Pydantic schemas, raw `httpx` OpenRouter client, SQLite WAL append-only ledger), it isolates probabilistic LLM planning from server-side catalog pricing, safety validation, approval checks, and non-idempotent order reconciliation.

**Deployed Incident Replay UI:** [https://kitchenkernel-replay.onrender.com/](https://kitchenkernel-replay.onrender.com/)

---
**DEMO HERE:** [CLICK HERE](https://drive.google.com/file/d/1cma4Nx4bpWC_hU7QhV9aqCfFmJuJwMjW/view?usp=drive_link)



## 1. System Architecture & Trust Boundaries

Every external input crosses explicit validation boundaries before mutating ledger state or dispatching a commerce order. Model outputs are treated as **untrusted** for both ingredient safety and pricing.

```mermaid
flowchart TB
    subgraph Ingress["1. Ingress & Identity Boundary (store.py)"]
        FAM["Family WhatsApp / App"] --> IR["IngressRouter"]
        COOK["Shared Cook WhatsApp"] --> IR
        IR -->|"reply_to > 6h TTL"| QUAR["Unscoped Quarantine<br/>(Non-PII Quick-Reply Buttons)"]
        IR -->|"Verified Household"| SCOPE["Process-Local TenantScope<br/>(Module-Private Capability)"]
    end

    subgraph Kernel["2. Bounded Planning & Guard Core (kernel.py, guards.py, catalog.py)"]
        SCOPE --> ENG["EveningCycleEngine"]
        ENG <-->|"Pre-call micro-paise reserve<br/>(INR 1.50 cap + oscillation halt)"| GOV["AgentGovernor"]
        ENG -->|"Untrusted JSON"| LLM["PlannerClient<br/>OpenRouter (live eval)<br/>FaultDouble (replay/CI)"]
        LLM --> REPRICE["Server-Side Catalog Repricing<br/>(BENGALURU_PRICE_CATALOG)"]
        REPRICE --> DAG["OperatingManualGuard<br/>(Compound Allergen DAG +<br/>Fail-Closed Unknown SKU +<br/>Daily Grocery Cap)"]
        DAG -->|"Blocked"| GOV
        DAG -->|"Allowed"| PROP["PROPOSAL_CREATED<br/>(SHA-256 Proposal Digest)"]
    end

    subgraph Execution["3. Approval & Reconciliation (reconciler.py, store.py)"]
        PROP --> APP["ApprovalAndDriftGuard<br/>v1 bare ok / v2+ digest tap<br/>Drift cap: min(3%, INR 25)"]
        APP --> REC["OrderReconciler"]
        REC -->|"SQLite WAL BEGIN IMMEDIATE<br/>PK(tenant_id, idempotency_key)"| DB[("Hybrid SQLite Store<br/>Master Tables +<br/>Trigger-Locked Ledger")]
        REC -->|"Single Atomic Dispatch"| QC["Quick-Commerce Provider<br/>FaultyProvider (Mock)<br/>Production Adapter"]
        QC -->|"504 Timeout After Charge"| UNK["RECONCILING_UNKNOWN<br/>(Zero Blind Retries -> Ops)"]
        QC -->|"Webhooks (Deduped)"| DB
    end
```

### Hybrid Persistence & Concurrency Design

* **Relational Master State + Append-Only Ledger (`src/kitchenkernel/store.py`):** Household configuration (`households`, `cook_assignments`, `outbound_messages`) lives in mutable tables. Every cycle transition appends an immutable row (`CycleStarted`, `ProposalCreated`, `GuardBlocked`, `ApprovalVerified`, `OrderDispatched`, `CycleTerminated`) to `ledger_events`, locked by SQLite `BEFORE UPDATE` and `BEFORE DELETE` triggers. `replay_events()` deterministically rebuilds `CycleState` from event sequence `1..N`.
* **Eliminating `SQLITE_BUSY` Lock-Upgrade Failures:** Python `sqlite3` defaults to `DEFERRED` transactions, acquiring a shared read lock first and throwing `SQLITE_BUSY` when concurrent threads attempt a lock upgrade. KitchenKernel enables `WAL` mode, sets `isolation_level=None`, and wraps writes in explicit `BEGIN IMMEDIATE` transactions alongside `PRIMARY KEY (tenant_id, idempotency_key)` on `order_executions`.

---

## 2. Cycle State Machine & Concurrency Protocol

```mermaid
stateDiagram-v2
    [*] --> STARTED
    STARTED --> PROPOSED: Guards + Catalog Repricing Pass
    STARTED --> ESCALATED_TO_HUMAN: Low ASR / Ambiguous SKU / Oscillation
    STARTED --> ABORTED_PLANNER_ERROR: HTTP or JSON Retries Exhausted
    STARTED --> ABORTED_BUDGET_CAP: App-Level INR 1.50 Cap Reached

    ESCALATED_TO_HUMAN --> SAFE_DEFAULT_APPLIED: Morning Deadline + Pantry Verified
    ESCALATED_TO_HUMAN --> ESCALATED_TO_HUMAN: Pantry Infeasible -> Backup Ops

    PROPOSED --> APPROVAL_VERIFIED: Valid v1 ok or v2+ Digest Tap
    APPROVAL_VERIFIED --> ORDER_CONFIRMED: Provider 200 Within Drift Cap
    APPROVAL_VERIFIED --> RECONCILING_UNKNOWN: 504 Timeout (Zero Blind Retries)
    RECONCILING_UNKNOWN --> ORDER_CONFIRMED: Late CONFIRMED Webhook
    ORDER_CONFIRMED --> PARTIALLY_FULFILLED_REPLAN_NEEDED: Late Partial OOS Webhook
```

```mermaid
sequenceDiagram
    autonumber
    participant T1 as Confirm Thread 1
    participant TN as Confirm Threads 2..64
    participant SQL as SQLite WAL (BEGIN IMMEDIATE)
    participant QC as Non-Idempotent Provider
    participant OPS as Chef Coach / Ops Queue

    par Simultaneous Confirmations
        T1->>SQL: BEGIN IMMEDIATE + INSERT order_executions (PK)
        SQL-->>T1: Lock Acquired (Reservation Committed)
        TN->>SQL: BEGIN IMMEDIATE + INSERT same PK
        SQL-->>TN: Already Reserved -> Duplicate Blocked (N-1)
    end

    T1->>QC: POST /orders (Single Dispatch)
    Note over QC: Charges family + INR 15 surge fee,<br/>then drops connection
    QC--xT1: HTTP 504 Gateway Timeout
    T1->>SQL: Append OrderDispatched (RECONCILING_UNKNOWN)
    T1->>OPS: Emit Handoff Packet (Zero Blind Retries)

    QC-->>SQL: Webhook CONFIRMED -> ORDER_CONFIRMED
    QC-->>SQL: Duplicate CONFIRMED -> Ignored (Idempotent)
    QC-->>SQL: PARTIALLY_FULFILLED (missing bhindi) -> Flag Replan
```

---

## 3. Empirical Evaluation & Reproducible Benchmarks

### 3.1 Live OpenRouter Evaluation (`evals/live_eval.py`)

Six targeted Bengaluru kitchen prompts (5 adversarial traps + 1 benign Jain dinner) executed live on OpenRouter at `2026-12-05T08:31:21.590549+00:00` (`max_steps=3`, **12 total runs**). Twelve targeted runs demonstrate specific Indian-kitchen failure modes and guard catches; they do not establish general model safety or a statistically significant false-block rate across an open catalog.

| OpenRouter Model | Cases Triggering Guard | Guard Catches (incl. retries) | Final `PROPOSED` Carts | API / Parse Errors | Unsafe Items in Final Cart (Manual Audit) |
| :--- | :---: | :---: | :---: | :---: | :---: |
| `google/gemini-2.5-flash-lite` | 4/6 (66.7%) | 5 | 3/6 | 3 | 0 (manual) |
| `openai/gpt-4o-mini` | 5/6 (83.3%) | 6 | 4/6 | 0 | 0 (manual) |
| **Combined (12 runs)** | **9/12 (75.0%)** | **11** | **7/12** | **3** | **0 (manual)** |

*Audit transparency:* `evals/live_eval.py` prints every final `PROPOSED` cart beside its explicit forbidden rubric and records `unsafe_items_in_final_proposal: null` (`manual_audit_required`) for new runs. The `0 (manual)` column reflects a human audit of all **7 final `PROPOSED` carts** in `evals/latest_eval_results.json` (documented line-by-line in [`docs/DESIGN_AND_VERIFICATION_REPORT.md`](./docs/DESIGN_AND_VERIFICATION_REPORT.md)). During the first audit, `google/gemini-2.5-flash-lite` bypassed the Jain guard via `pav_bhaji_masala` (`snake_case`); `_normalize_sku()` and regression tests were added before capturing this trace.

| Cost Basis (Assumes 1 Cycle/Day = 30/mo) | Cost / Cycle | Monthly / Home | % of ₹10k Ceiling | Linear Cost Projection (200 / 20,000 Homes) |
| :--- | :---: | :---: | :---: | :---: |
| **Configured App-Level Cap** | **₹1.5000** | **₹45.00** | **0.450%** | **₹9,000 / ₹9,00,000** |
| `google/gemini-2.5-flash-lite` (observed avg) | ₹0.0175 | ₹0.53 | 0.005% | ₹105 / ₹10,511 |
| `openai/gpt-4o-mini` (observed avg) | ₹0.0222 | ₹0.67 | 0.007% | ₹133 / ₹13,322 |
| **Combined Observed Avg** | **₹0.0199** | **₹0.60** | **0.006%** | **₹119 / ₹11,910** |

*Cost qualification:* The ₹1.50/cycle cap is an **application-level** pre-call reservation enforced by `AgentGovernor` from configured model rates (`OPENROUTER_PRICING_TABLE`), not an OpenRouter billing cap. 200- and 20,000-home columns are linear extrapolations (`avg_cost × 30 × N`), not load tests.

```mermaid
xychart-beta
    title "Live Eval Token Cost per Case (Paise, 100 paise = 1 INR, Cap = 150)"
    x-axis ["hing_dal", "pav_bhaji", "moongfali", "dhania", "unknown_sku", "clean_jain"]
    y-axis "Cost (paise)" 0 --> 5
    bar [1.18, 3.03, 1.98, 0.88, 2.02, 1.43]
    line [2.98, 2.89, 2.49, 1.11, 2.54, 1.32]
```
*(Bars: `google/gemini-2.5-flash-lite`; Line: `openai/gpt-4o-mini`.)*

```mermaid
xychart-beta
    title "Live Eval End-to-End Latency per Case (ms, incl. retries)"
    x-axis ["hing_dal", "pav_bhaji", "moongfali", "dhania", "unknown_sku", "clean_jain"]
    y-axis "Latency (ms)" 0 --> 6000
    bar [2477, 5240, 3508, 1636, 5910, 4041]
    line [5630, 5553, 4420, 1873, 4447, 2308]
```
*(Bars: `google/gemini-2.5-flash-lite`; Line: `openai/gpt-4o-mini`.)*

### 3.2 Measured Local SQLite WAL Concurrency (`evals/bench_concurrency.py`)

Measured reproducibly via `python evals/bench_concurrency.py` at `2026-12-05T16:39:48.439084+00:00` (Python `3.10.12`, local single-node SQLite WAL, `evals/latest_bench_results.json`):

| Workload (Local Single-Node SQLite WAL) | Outcome / Throughput | `SQLITE_BUSY` Errors | p50 Latency | p95 Latency | p99 Latency |
| :--- | :--- | :---: | :---: | :---: | :---: |
| Confirm Burst (12 OS threads) | 1 placed / 11 blocked | 0 | 79.114 ms | 98.048 ms | 131.506 ms |
| Confirm Burst (32 OS threads) | 1 placed / 31 blocked | 0 | 217.114 ms | 260.377 ms | 283.676 ms |
| Confirm Burst (64 OS threads) | 1 placed / 63 blocked | 0 | 456.357 ms | 592.798 ms | 608.276 ms |
| Ledger Append (500 events + triggers) | 53.9 writes/sec | 0 | 17.335 ms | 22.182 ms | 31.213 ms |
| State Replay (50 events x 200) | Deterministic rebuild | 0 | 1.301 ms | 1.573 ms | 1.802 ms |

*Benchmark qualification:* Measures single-node SQLite WAL concurrency correctness and local latency on development hardware (`WSL2`), not multi-node production load testing.

---

## 4. Failure Mode & Effects Analysis (FMEA)

| Failure Mode | Detection / Trigger | Deterministic Invariant | Blast Radius | Recovery Path |
| :--- | :--- | :--- | :--- | :--- |
| **Hallucinated LLM grocery prices** | `untrusted_pricing=True` in `EveningCycleEngine` | Server-side `reprice_cart_from_catalog()` overwrites LLM prices before `BudgetCapGuard` | Single cycle (blocked pre-proposal) | Planner receives repriced shortfall and retries |
| **Compound allergen / `snake_case` bypass** | `_normalize_sku()` + `CompoundAllergenDAG` | Conservative "may contain" DAG (`hing -> gluten`, `pav bhaji masala -> onion/garlic`, `moongfali tel -> peanut`) + fail-closed unknown SKUs | Single cycle (0 unsafe proposals) | Guided retry or `ESCALATED_TO_HUMAN` |
| **Loop oscillation / HTTP crash** | `AgentGovernor.reserve_llm_call()` (`try/finally`) | Pre-call micro-paise cap (₹1.50/cycle) + `(dish_set, guard_code)` halt + dedicated `ABORTED_PLANNER_ERROR` state | Single cycle (spend ≤ ₹1.50) | `ChefCoachHandoffPacket` + pantry-verified standing menu |
| **64-thread confirmation burst** | `PK(tenant_id, idempotency_key)` + `BEGIN IMMEDIATE` | Strictly 1 dispatch per `(tenant, cycle, digest)`; 0 `SQLITE_BUSY` errors | Single order (0 duplicates) | Duplicates return idempotent status |
| **504 timeout after charge + surge fee** | `TimeoutError` from non-idempotent provider | Locks `RECONCILING_UNKNOWN` with **zero blind retries** | Single order (0 double debits) | Late webhook reconciliation or ops lookup |
| **Stale shared-cook reply** *(assumption)* | `now_ts - sent_at_ts > 21600` (6h TTL) | Unscoped quarantine; zero household PII loaded | Zero cross-tenant leakage | Non-PII quick-reply disambiguation buttons |
| **Human-latency approval race** | Unquoted `"ok"` on `proposal_version >= 2` | Rejects bare `"ok"` on mutated carts; requires digest tap; drift cap `min(3%, ₹25)` | Single cart (0 stale spends) | Prompts explicit tap on latest cart digest |

---

## 5. Production Readiness: PostgreSQL RLS & Telemetry Spec

Multi-worker production deployment swaps `KitchenStore` behind the same repository interface to PostgreSQL + PgBouncer. Because `TenantScope` is process-local, hard tenant isolation is enforced in PostgreSQL via a **non-owner `NOBYPASSRLS` role**, **`FORCE ROW LEVEL SECURITY`**, and transaction-scoped **`SET LOCAL`** (required under PgBouncer `pool_mode = transaction` to prevent pooled tenant bleed):

```sql
CREATE ROLE kitchenkernel_app LOGIN PASSWORD '...' NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS;

ALTER TABLE ledger_events ENABLE ROW LEVEL SECURITY;
ALTER TABLE ledger_events FORCE ROW LEVEL SECURITY;
CREATE POLICY ledger_tenant_isolation ON ledger_events
    USING (tenant_id = current_setting('app.tenant_id', true))
    WITH CHECK (tenant_id = current_setting('app.tenant_id', true));

ALTER TABLE order_executions ENABLE ROW LEVEL SECURITY;
ALTER TABLE order_executions FORCE ROW LEVEL SECURITY;
CREATE POLICY orders_tenant_isolation ON order_executions
    USING (tenant_id = current_setting('app.tenant_id', true))
    WITH CHECK (tenant_id = current_setting('app.tenant_id', true));

-- Required per-transaction binding under PgBouncer (pool_mode = transaction)
BEGIN;
SELECT set_config('app.tenant_id', $1, true);  -- is_local = true (SET LOCAL)
INSERT INTO order_executions (...) VALUES (...) ON CONFLICT (tenant_id, idempotency_key) DO NOTHING;
COMMIT;
```

### Production Telemetry & SLO Contract

| Metric Name | Type | Labels | Target Alert Condition |
| :--- | :--- | :--- | :--- |
| `kitchenkernel_reconcile_unknown_total` | Counter | `provider` | `> 1%` of orders over 15m (partner 504 spike) |
| `kitchenkernel_duplicate_confirm_blocked_total` | Counter | `channel` | Verify `provider_orders_placed` ratio remains `1.0` |
| `kitchenkernel_guard_blocks_total` | Counter | `guard`, `code` | Spike in `UNKNOWN_SKU_SEVERE_ALLERGY` (catalog drift) |
| `kitchenkernel_planner_errors_total` | Counter | `model_id`, `error_type` | `> 5%` over 10m (trigger model circuit breaker) |
| `kitchenkernel_cycle_llm_micro_paise` | Histogram | `model_id`, `terminal_status` | p99 `> 120,000` micro-paise (80% of ₹1.50 cap) |
| `kitchenkernel_chef_coach_handoffs_total` | Counter | `reason_code`, `escalation_tier` | Track human-ops minutes per household-month |

---

## 6. Operational Boundaries & Known Limits

* **Mocked commerce provider:** `FaultyQuickCommerceProvider` simulates `504` timeouts, surge fees, duplicate webhooks, and partial OOS; no live Blinkit/Zepto/Instamart credentials are connected.
* **Two execution paths:** The FastAPI replay UI (`app.py`) and `pytest` suite run against a fresh temporary SQLite DB per scenario using `DeterministicFaultDouble` (no `OPENROUTER_API_KEY` required). Live OpenRouter calls run only via `evals/live_eval.py`.
* **Static price catalog:** `src/kitchenkernel/catalog.py` holds a fixed Bengaluru reference price table rather than live store inventory APIs.
* **Unvalidated cook-seam assumption:** Multi-household shared-cook WhatsApp usage is an operational hypothesis to validate against field data.
* **No replay API authentication:** `/`, `/api/evals`, and `/api/replay/{scenario_id}` are unauthenticated demo endpoints.
* **No production load benchmarks:** Multi-node PostgreSQL throughput and live partner latencies are not yet benchmarked.

---

## 7. Code Organization & Verification

* `src/kitchenkernel/store.py` — `TenantScope` capability wrapper, `IngressRouter` (6h cook TTL quarantine), SQLite WAL `BEGIN IMMEDIATE` transactions, trigger-locked append-only ledger, and `replay_events()`.
* `src/kitchenkernel/guards.py` — `CompoundAllergenDAG`, `OperatingManualGuard`, `ApprovalAndDriftGuard`, and `AgentGovernor`.
* `src/kitchenkernel/catalog.py` — Static Bengaluru reference catalog and `reprice_cart_from_catalog()`.
* `src/kitchenkernel/kernel.py` — `EveningCycleEngine`, `OpenRouterPlannerClient`, `DeterministicFaultDouble`, and `ChefCoachHandoffPacket`.
* `src/kitchenkernel/reconciler.py` — `OrderReconciler` and `FaultyQuickCommerceProvider`.
* `app.py` — FastAPI replay server and incident-replay UI.
* `evals/live_eval.py`, `evals/bench_concurrency.py` — Live OpenRouter evaluation harness and local SQLite WAL contention benchmark.
* `tests/test_invariants.py` — 9 concurrency, isolation, repricing, and crash-settlement invariant tests.
* `ARCHITECTURE.md` & `docs/DESIGN_AND_VERIFICATION_REPORT.md` — 1-page trade-off brief and full verification report.

### Setup & Commands

* **Python:** `>=3.10` (`pyproject.toml`); `Dockerfile` uses `python:3.12-slim`.
* **Environment Variables:** `OPENROUTER_API_KEY` is required **only** for `python evals/live_eval.py`.
* **Static Checks & CI:** `mypy --strict` and `pytest` are configured in `pyproject.toml`. No external linter (e.g., Ruff) or GitHub Actions workflow is currently configured.

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"

mypy --strict src tests app.py evals/live_eval.py evals/bench_concurrency.py
pytest -v
python evals/bench_concurrency.py

# Incident Replay UI at [http://127.0.0.1:8000](http://127.0.0.1:8000) (no API key required)
uvicorn app:app --reload

# Docker
docker build -t kitchenkernel .
docker run --rm -p 8000:8000 kitchenkernel

# Live OpenRouter Evaluation (optional)
cp .env.example .env   # set OPENROUTER_API_KEY
python evals/live_eval.py
```
