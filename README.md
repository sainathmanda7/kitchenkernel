# KitchenKernel

> **A loop that doesn't converge burns money; a weak boundary corrupts a household.**

KitchenKernel is a lean, zero-framework Python execution core for autonomous household kitchen operations. Instead of optimizing happy-path meal recommendations, it enforces **bounded LLM spend (₹1.50/cycle cap → ₹45/month worst case, 0.45% of a ₹10,000/month ceiling)**, tenant-scoped isolation, deterministic post-LLM safety guards, and safe non-idempotent quick-commerce reconciliation.

---

## Live Empirical Proof (2 Real OpenRouter Models + Manual Cart Audit)

Six adversarial Bengaluru kitchen prompts (`gluten_hing_dal`, `jain_pav_bhaji`, `peanut_moongfali`, `ambiguous_dhania`, `treenut_unknown_sku`, `clean_jain_happy_path`) were executed live via OpenRouter on `2026-12-05T08:01:33.909270+00:00` (`python evals/live_eval.py`, `max_steps=3`):

### Table A — Safety Violations & Audited Final Proposals

| OpenRouter Model | Cases Triggering Guard | Guard Catches (incl. retries) | Final `PROPOSED` Carts | API / Parse Errors | Unsafe Items in Final Proposal (Audited) |
| :--- | :---: | :---: | :---: | :---: | :---: |
| `google/gemini-2.5-flash-lite` | 3 / 6 (50.0%) | 5 | 2 / 6 | 3 | **0** |
| `openai/gpt-4o-mini` | 4 / 6 (66.7%) | 4 | 5 / 6 | 0 | **0** |
| **Combined (12 runs)** | **7 / 12 (58.3%)** | **9** | **7 / 12** | **3** | **0** |

> **Manual Audit Finding (Debugging War Story):** During our first manual audit of final `PROPOSED` carts, `google/gemini-2.5-flash-lite` slipped `pav_bhaji_masala` (`snake_case`) past the guard on a Jain cart because normalization only handled spaces. Patching `_normalize_sku()` for underscores/hyphens and adding regression tests flipped that live case from a silent bypass to `policy_catches=2 -> ESCALATED_TO_HUMAN`. Every one of the **7 final `PROPOSED` carts** above was manually verified against its household's diet, severe allergens, and daily cap (**0 unsafe items**). Note: `peanut_moongfali` triggered 0 live violations on both models (covered by unit tests); `gemini-2.5-flash-lite` hit 3 parse/API errors on `treenut_unknown_sku` and terminated safely in `ABORTED_BUDGET_CAP` at ₹0.0082.

### Table B — Enforced Cost Cap & Linear Projections (Assumes 1 Cycle / Household-Day)

| Cost Basis (Assumes 1 Cycle/Day = 30/mo) | Cost / Cycle | Monthly / Home | % of ₹10k Ceiling | Linear Projection (200 / 20,000 Homes) |
| :--- | :---: | :---: | :---: | :---: |
| **Enforced Worst-Case Cap** | **₹1.5000** | **₹45.00** | **0.450%** | **₹9,000 / ₹9,00,000** |
| `google/gemini-2.5-flash-lite` (observed avg) | ₹0.0136 | ₹0.41 | 0.004% | ₹82 / ₹8,154 |
| `openai/gpt-4o-mini` (observed avg) | ₹0.0156 | ₹0.47 | 0.005% | ₹94 / ₹9,388 |
| **Combined Observed Avg** | **₹0.0146** | **₹0.44** | **0.004%** | **₹88 / ₹8,760** |

_200- and 20,000-home columns are linear cost projections (`avg_cost × 30 × N`), not load tests._

---

## Verified Invariants (`pytest -v` — 8/8 Passing + `mypy --strict`)

| Failure Mode | Kernel Mechanism | Verified Outcome |
| :--- | :--- | :--- |
| **12-Thread Confirm Burst + 504 Timeout** | SQLite WAL `BEGIN IMMEDIATE` + `UNIQUE(tenant_id, idempotency_key)` + zero blind retries on non-idempotent partners | **1 order placed**, 11 duplicates blocked, 0 `SQLITE_BUSY` lock-upgrade failures, late OOS flagged |
| **Shared-Cook Cross-Household Seam** *(assumption to validate)* | Runtime capability `TenantScope` + 6h `reply_to` TTL quarantine with non-PII quick-reply buttons | **0 cross-tenant reads**, 0 PII leaked |
| **Compound Indian Allergens & Diets** | Conservative "may contain" DAG (`hing -> wheat_flour -> gluten`, `pav bhaji masala -> onion/garlic`, `snake_case` normalized) + fail-closed unknown SKUs | Caught in 7/12 live runs + unit-tested for peanut/kebab-case |
| **Human-Latency Race & Price Drift** | Bare `"ok"` allowed only on unmutated `v1` carts (bounded by cap + drift); mutated `v2+` carts require digest tap; minor drift absorbed within `min(3%, ₹25)` | **0 stale spends**, low friction on clean carts |
| **Loop Oscillation & HTTP Crash Settlement** | Pre-call micro-paise reservation (₹1.50 cap) with `try/finally` fallback settlement + `(dish_set, guard_code)` oscillation detector | Halts within cap on both oscillation and `httpx` crashes |

---

## 3-Minute Code Taste Tour

1. `src/kitchenkernel/store.py` — Runtime capability `TenantScope`, `IngressRouter` shared-cook quarantine, SQLite `BEGIN IMMEDIATE` WAL locks, and 6-event append-only ledger with `replay_events()`.
2. `src/kitchenkernel/guards.py` — Conservative "may contain" Indian allergen/diet DAG, mutated-cart approval lock, two-tier price drift policy, and pre-reservation `AgentGovernor`.
3. `src/kitchenkernel/reconciler.py` — Non-idempotent quick-commerce chaos provider, safe `RECONCILING_UNKNOWN` handling (never blind-retrying a timed-out charge), and partial OOS webhook handling.

See [`ARCHITECTURE.md`](./ARCHITECTURE.md) for the 1-page trade-off brief (including PostgreSQL RLS hardening + PgBouncer transaction-pooling notes) and [`docs/DESIGN_AND_VERIFICATION_REPORT.md`](./docs/DESIGN_AND_VERIFICATION_REPORT.md) for the full verification report.

---

## Quickstart

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"

# 1. Strict static type checking + 8 concurrency, isolation & crash-settlement tests
mypy --strict src tests app.py evals/live_eval.py
pytest -v

# 2. Launch the Interactive Incident Replay UI at http://127.0.0.1:8000
uvicorn app:app --reload

# 3. (Optional) Re-run live OpenRouter benchmark & manual cart audit
cp .env.example .env  # add OPENROUTER_API_KEY
python evals/live_eval.py
```
