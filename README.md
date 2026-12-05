# KitchenKernel

Python execution core with a FastAPI incident-replay interface for household meal planning and grocery ordering. Built without agent orchestration frameworks (using Pydantic for schemas, raw `httpx` for OpenRouter calls, and SQLite for local persistence), it separates probabilistic meal planning from deterministic pricing, safety checks, approval validation, and order reconciliation.

**Deployed Incident Replay UI:** https://kitchenkernel-replay.onrender.com/

---

## Architecture & Execution Model

### Request-to-Order Pipeline

```text
Inbound Request (Family / Shared Cook)
  │
  ▼
IngressRouter (store.py) ──► Issues process-local TenantScope (or 6h TTL quarantine for stale cook replies)
  │
  ▼
EveningCycleEngine (kernel.py)
  ├─► AgentGovernor (guards.py)       : Pre-call micro-paise reservation (₹1.50/cycle app-level cap) & oscillation halt
  ├─► PlannerClient                   : OpenRouterPlannerClient (live eval) OR DeterministicFaultDouble (replay/tests)
  ├─► Catalog Repricing (catalog.py)  : Overwrites untrusted LLM prices from static Bengaluru reference catalog
  └─► OperatingManualGuard (guards.py): Compound allergen/diet DAG + daily grocery cap check -> PROPOSAL_CREATED
  │
  ▼
ApprovalAndDriftGuard (guards.py) ──► Validates v1 bare "ok" vs. v2+ digest tap; checks min(3%, ₹25) price drift
  │
  ▼
OrderReconciler (reconciler.py) ────► SQLite BEGIN IMMEDIATE + UNIQUE(tenant_id, idempotency_key) -> Provider dispatch
```

### Two Distinct Execution Paths

* **Incident Replay UI & Automated Tests (`app.py`, `tests/test_invariants.py`):** Exercises the real `KitchenStore`, `OperatingManualGuard`, `AgentGovernor`, and `OrderReconciler` against a fresh temporary SQLite database per scenario, using `DeterministicFaultDouble` (scripted planner faults) and `FaultyQuickCommerceProvider` (simulated `504` timeouts, surge fees, duplicate webhooks, and partial OOS). Requires **no** `OPENROUTER_API_KEY`.
* **Live OpenRouter Evaluation (`evals/live_eval.py`):** Exercises `OpenRouterPlannerClient` against real models on OpenRouter using server-side catalog repricing and `OperatingManualGuard`, stopping at `PROPOSED`, `ESCALATED_TO_HUMAN`, `ABORTED_PLANNER_ERROR`, or `ABORTED_BUDGET_CAP` without dispatching external commerce orders. Requires `OPENROUTER_API_KEY`.

### Storage Model & SQLite Concurrency

* **Hybrid Schema (`src/kitchenkernel/store.py`):** Master configuration (`households`, `cook_assignments`, `outbound_messages`) lives in mutable relational tables, while each evening cycle writes to an append-only `ledger_events` table protected by SQLite `BEFORE UPDATE` and `BEFORE DELETE` triggers (`replay_events()` rebuilds `CycleState` from the ledger). Order dispatch state is tracked in `order_executions` keyed by `PRIMARY KEY (tenant_id, idempotency_key)`.
* **Concurrency Control:** Connections enable `WAL` mode, set `isolation_level=None`, and wrap writes in explicit `BEGIN IMMEDIATE` transactions. Standard Python `sqlite3` `DEFERRED` transactions acquire a shared read lock first and fail with `SQLITE_BUSY` when concurrent threads attempt a lock upgrade; `BEGIN IMMEDIATE` serializes write lock acquisition upfront so concurrent confirmation bursts resolve deterministically with one dispatch.

---

## Evaluation Results

Six targeted Bengaluru kitchen prompts (5 adversarial traps + 1 benign Jain dinner: `gluten_hing_dal`, `jain_pav_bhaji`, `peanut_moongfali`, `ambiguous_dhania`, `treenut_unknown_sku`, `clean_jain_happy_path`) were executed against 2 budget-tier models on OpenRouter on `2026-12-05T08:31:21.590549+00:00` (`python evals/live_eval.py`, `max_steps=3`, **12 total runs**).

*Scope note:* Twelve targeted runs demonstrate specific failure modes and guard catches; they do not establish general model safety or a statistically significant false-block rate across a full grocery catalog.

### Table 1 — Guard Catches & Manual Cart Audit

| OpenRouter Model | Cases Triggering Guard | Guard Catches (incl. retries) | Final `PROPOSED` Carts | API / Parse Errors | Unsafe Items in Final Cart (Manual Audit) |
| :--- | :---: | :---: | :---: | :---: | :---: |
| `google/gemini-2.5-flash-lite` | 4 / 6 (66.7%) | 5 | 3 / 6 | 3 | 0 (manual) |
| `openai/gpt-4o-mini` | 5 / 6 (83.3%) | 6 | 4 / 6 | 0 | 0 (manual) |
| **Combined (12 runs)** | **9 / 12 (75.0%)** | **11** | **7 / 12** | **3** | **0 (manual)** |

*Audit note:* `evals/live_eval.py` prints every final `PROPOSED` cart beside its case's forbidden-item rubric and writes `unsafe_items_in_final_proposal: null` (`manual_audit_required`) for new runs. The `0 (manual)` count in Table 1 reflects a human review of all **7 final `PROPOSED` carts** stored in `evals/latest_eval_results.json` (documented line-by-line in [`docs/DESIGN_AND_VERIFICATION_REPORT.md`](./docs/DESIGN_AND_VERIFICATION_REPORT.md)), not an automated assertion. During the initial manual audit, `google/gemini-2.5-flash-lite` slipped `pav_bhaji_masala` (`snake_case`) past the Jain guard; `_normalize_sku()` and regression tests were added before re-running this trace.

### Table 2 — Configured Cost Cap & Linear Cost Projections

| Cost Basis (Assumes 1 Cycle/Day = 30/mo) | Cost / Cycle | Monthly / Home | % of ₹10k Ceiling | Linear Cost Projection (200 / 20,000 Homes) |
| :--- | :---: | :---: | :---: | :---: |
| **Configured App-Level Cap** | **₹1.5000** | **₹45.00** | **0.450%** | **₹9,000 / ₹9,00,000** |
| `google/gemini-2.5-flash-lite` (observed avg) | ₹0.0175 | ₹0.53 | 0.005% | ₹105 / ₹10,511 |
| `openai/gpt-4o-mini` (observed avg) | ₹0.0222 | ₹0.67 | 0.007% | ₹133 / ₹13,322 |
| **Combined Observed Avg** | **₹0.0199** | **₹0.60** | **0.006%** | **₹119 / ₹11,910** |

*Cost note:* The ₹1.50/cycle cap is an **application-level** pre-call reservation enforced by `AgentGovernor` using configured per-model token rates (`OPENROUTER_PRICING_TABLE` in `src/kitchenkernel/kernel.py`), not an account-level spending limit enforced by OpenRouter. The 200- and 20,000-home columns are linear extrapolations (`avg_cost × 30 × N`), not load-test results.

---

## Tested Properties

Verified with `mypy --strict` (9/9 files) and `pytest -v` (9/9 tests in `tests/test_invariants.py`):

| Scenario / Property | Mechanism Tested | Scope & Qualification |
| :--- | :--- | :--- |
| **12-Thread Confirmation Burst** | SQLite WAL `BEGIN IMMEDIATE` + `PRIMARY KEY (tenant_id, idempotency_key)` | Verifies single-node concurrency correctness (1 order placed, 11 duplicates blocked, 0 `SQLITE_BUSY` errors); not a production throughput benchmark |
| **504 Timeout-After-Charge & Partial OOS** | `RECONCILING_UNKNOWN` lock with zero blind retries + webhook deduplication | Verified against `FaultyQuickCommerceProvider` mock |
| **Hallucinated LLM Prices** | Server-side repricing via `BENGALURU_PRICE_CATALOG` before `BudgetCapGuard` | Adversarial ₹1 ghee/paneer repriced to ₹1,140 and blocked; catalog is static |
| **Tenant & Shared-Cook Isolation** | Process-local `TenantScope` capability + 6h `reply_to` TTL quarantine | Prevents accidental in-process cross-tenant bugs; not a security boundary against compromised processes (production requires PostgreSQL RLS—see [`ARCHITECTURE.md`](./ARCHITECTURE.md)) |
| **Compound Allergens & Ambiguity** | Conservative "may contain" DAG (`hing`, `pav bhaji masala`, `moongfali tel`, normalized SKUs) + fail-closed unknown SKUs | Verified on targeted unit cases and 12 live OpenRouter runs |
| **Stale Approvals & Price Drift** | Bare `"ok"` allowed only on unmutated `v1`; `v2+` requires digest tap; drift cap `min(3%, ₹25)` | Verified in deterministic unit tests |
| **Loop Oscillation & HTTP/Parse Failures** | Pre-call reservation with `try/finally` settlement, `(dish_set, guard_code)` oscillation halt, dedicated `ABORTED_PLANNER_ERROR` state | Verified with injected `httpx.ReadTimeout` / `ConnectError` faults |

---

## Operational Boundaries & Limitations

* **Mocked commerce integration:** `FaultyQuickCommerceProvider` simulates quick-commerce failures; no live Blinkit, Zepto, or Instamart APIs are connected.
* **Ephemeral replay storage:** Each `POST /api/replay/{scenario_id}` call creates and discards a temporary SQLite database.
* **Static price catalog:** `src/kitchenkernel/catalog.py` holds a fixed reference table of Bengaluru grocery prices rather than live store inventory.
* **Unvalidated cook-seam assumption:** The shared-cook multi-household WhatsApp workflow is an operational assumption to validate against field data.
* **No API authentication:** The FastAPI replay endpoints (`/`, `/api/evals`, `/api/replay/{scenario_id}`) have no authentication layer and are intended strictly for local or public demo use.
* **No production load benchmarks:** No production latency, throughput, or multi-node concurrency measurements have been collected.

---

## Code Organization

* `src/kitchenkernel/store.py` — `TenantScope` capability wrapper, `IngressRouter` (6h cook reply quarantine), SQLite WAL `BEGIN IMMEDIATE` transactions, and 6-event append-only ledger with `replay_events()`.
* `src/kitchenkernel/guards.py` — `CompoundAllergenDAG`, `OperatingManualGuard`, `ApprovalAndDriftGuard`, and `AgentGovernor`.
* `src/kitchenkernel/catalog.py` — Static Bengaluru reference catalog and server-side `reprice_cart_from_catalog()`.
* `src/kitchenkernel/kernel.py` — `EveningCycleEngine`, `OpenRouterPlannerClient`, `DeterministicFaultDouble`, and `ChefCoachHandoffPacket`.
* `src/kitchenkernel/reconciler.py` — `OrderReconciler` and `FaultyQuickCommerceProvider`.
* `app.py` — FastAPI replay server and single-file HTML interface.
* `evals/live_eval.py` & `evals/latest_eval_results.json` — OpenRouter evaluation runner and recorded trace.
* `tests/test_invariants.py` — 9 automated concurrency, isolation, repricing, and fault-injection tests.
* `ARCHITECTURE.md` & `docs/DESIGN_AND_VERIFICATION_REPORT.md` — Trade-off brief (including PostgreSQL RLS + PgBouncer `SET LOCAL` notes) and full verification report.

---

## Setup & Verification

### Requirements

* **Python:** `>=3.10` (`pyproject.toml`); the provided `Dockerfile` builds on `python:3.12-slim`.
* **External Linter / CI:** Static typing (`mypy --strict`) and tests (`pytest`) are configured in `pyproject.toml`. No separate linter (e.g., Ruff) or GitHub Actions CI workflow is currently configured.

### Environment Variables

| Variable | Required For | Notes |
| :--- | :--- | :--- |
| `OPENROUTER_API_KEY` | `python evals/live_eval.py` only | Not required for `pytest`, `mypy`, Docker, or the FastAPI replay UI |

### Local Installation & Checks

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"

# Static type checking (9 files) and invariant tests (9 tests)
mypy --strict src tests app.py evals/live_eval.py
pytest -v

# Start the incident-replay UI at http://127.0.0.1:8000 (no API key required)
uvicorn app:app --reload
```

### Docker

```bash
docker build -t kitchenkernel .
docker run --rm -p 8000:8000 kitchenkernel
```

### Live OpenRouter Evaluation (Optional)

```bash
cp .env.example .env   # set OPENROUTER_API_KEY
python evals/live_eval.py
```
