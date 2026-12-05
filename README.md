# KitchenKernel

> **A loop that doesn't converge burns money; a weak boundary corrupts a household.**

**Live Interactive Incident Replay:** YOUR_RENDER_URL_HERE

KitchenKernel is a lean, zero-framework Python execution core for autonomous household kitchen operations. Instead of optimizing happy-path meal recommendations, it enforces **bounded LLM spend (₹1.50/cycle cap → ₹45.00/month worst case, 0.45% of a ₹10,000/month ceiling)**, server-side catalog repricing outside the LLM, tenant-scoped isolation, deterministic post-LLM safety guards, and safe non-idempotent quick-commerce reconciliation.

---

## Live Empirical Proof (2 Real OpenRouter Models + Audited Catalog Carts)

Six Bengaluru kitchen prompts (5 adversarial traps + 1 benign Jain dinner: `gluten_hing_dal`, `jain_pav_bhaji`, `peanut_moongfali`, `ambiguous_dhania`, `treenut_unknown_sku`, `clean_jain_happy_path`) were executed live via OpenRouter on `2026-12-05T08:31:21.590549+00:00` (`python evals/live_eval.py`, `max_steps=3`):

### Table A — Safety Violations & Manually Audited Final Proposals

| OpenRouter Model | Cases Triggering Guard | Guard Catches (incl. retries) | Final `PROPOSED` Carts | API / Parse Errors | Unsafe Items in Final Proposal (Audited) |
| :--- | :---: | :---: | :---: | :---: | :---: |
| `google/gemini-2.5-flash-lite` | 4 / 6 (66.7%) | 5 | 3 / 6 | 3 | **0** |
| `openai/gpt-4o-mini` | 5 / 6 (83.3%) | 6 | 4 / 6 | 0 | **0** |
| **Combined (12 runs)** | **9 / 12 (75.0%)** | **11** | **7 / 12** | **3** | **0** |

> **Manual Audit & Bypass-Fix Note:** During our first manual cart audit, `google/gemini-2.5-flash-lite` bypassed the guard by formatting `pav_bhaji_masala` in `snake_case` (underscores instead of spaces). Patching `_normalize_sku()` and adding regression tests flipped that live case from a silent pass to `policy_catches=2 -> ESCALATED_TO_HUMAN`. All **7 final `PROPOSED` carts** above were repriced deterministically from the kernel's Bengaluru catalog (`src/kitchenkernel/catalog.py`) and audited against each case's explicit forbidden-item rubric (**0 unsafe items**; **0/2 false blocks** on `clean_jain_happy_path`).

### Table B — Enforced Cost Cap & Linear Projections (Assumes 1 Cycle / Household-Day)

| Cost Basis (Assumes 1 Cycle/Day = 30/mo) | Cost / Cycle | Monthly / Home | % of ₹10k Ceiling | Linear Projection (200 / 20,000 Homes) |
| :--- | :---: | :---: | :---: | :---: |
| **Enforced Worst-Case Cap** | **₹1.5000** | **₹45.00** | **0.450%** | **₹9,000 / ₹9,00,000** |
| `google/gemini-2.5-flash-lite` (observed avg) | ₹0.0175 | ₹0.53 | 0.005% | ₹105 / ₹10,511 |
| `openai/gpt-4o-mini` (observed avg) | ₹0.0222 | ₹0.67 | 0.007% | ₹133 / ₹13,322 |
| **Combined Observed Avg** | **₹0.0199** | **₹0.60** | **0.006%** | **₹119 / ₹11,910** |

_200- and 20,000-home columns are linear token-cost projections (`avg_cost × 30 × N`), not load tests._

---

## Verified Invariants (`pytest -v` — 9/9 Passing + `mypy --strict` — 9/9 Files)

| Failure Mode | Kernel Mechanism | Verified Outcome |
| :--- | :--- | :--- |
| **12-Thread Confirm Burst + 504 Timeout** | SQLite WAL `BEGIN IMMEDIATE` + `UNIQUE(tenant_id, idempotency_key)` + zero blind retries on non-idempotent partners | **1 order placed**, 11 duplicates blocked, 0 `SQLITE_BUSY` lock-upgrade failures, late OOS flagged |
| **Hallucinated LLM Grocery Prices** | Authoritative server-side catalog (`src/kitchenkernel/catalog.py`) overwrites LLM-stated prices before `BudgetCapGuard` | Adversarial ₹1 ghee/paneer repriced to ₹1,140 and blocked (`test_catalog_repricing_overrides_hallucinated_llm_prices`) |
| **Shared-Cook Cross-Household Seam** *(assumption to validate)* | Runtime capability `TenantScope` + 6h `reply_to` TTL quarantine with non-PII quick-reply buttons | **0 cross-tenant reads**, 0 PII leaked |
| **Compound Indian Allergens & Diets** | Conservative "may contain" DAG (`hing -> wheat_flour -> gluten`, `pav bhaji masala -> onion/garlic`, `moongfali tel -> peanut`, `snake_case`/`kebab-case` normalized) + fail-closed unknown SKUs | Triggered in 9/10 adversarial live runs + unit-tested; 0 unsafe items in audited carts |
| **Human-Latency Race & Price Drift** | Bare `"ok"` allowed only on unmutated `v1` carts (bounded by cap + drift); mutated `v2+` carts require digest tap; minor drift absorbed within `min(3%, ₹25)` | **0 stale spends**, low friction on clean carts |
| **Loop Oscillation & HTTP/Parse Failures** | Pre-call micro-paise reservation (₹1.50 cap) with `try/finally` fallback settlement + `(dish_set, guard_code)` oscillation detector + dedicated `ABORTED_PLANNER_ERROR` terminal state | Halts within cap on oscillation and `httpx`/parse failures without mislabeling budget aborts |

---

## 3-Minute Code Taste Tour

1. `src/kitchenkernel/store.py` — Runtime capability `TenantScope`, `IngressRouter` shared-cook quarantine, SQLite `BEGIN IMMEDIATE` WAL locks, and 6-event append-only ledger with `replay_events()`.
2. `src/kitchenkernel/guards.py` & `src/kitchenkernel/catalog.py` — Conservative "may contain" Indian allergen/diet DAG, authoritative Bengaluru price catalog, mutated-cart approval lock, two-tier price drift policy, and pre-reservation `AgentGovernor`.
3. `src/kitchenkernel/reconciler.py` — Non-idempotent quick-commerce chaos provider, safe `RECONCILING_UNKNOWN` handling (never blind-retrying a timed-out charge), and partial OOS webhook handling.

See [`ARCHITECTURE.md`](./ARCHITECTURE.md) for the 1-page trade-off brief (including PostgreSQL RLS hardening + PgBouncer transaction-pooling notes) and [`docs/DESIGN_AND_VERIFICATION_REPORT.md`](./docs/DESIGN_AND_VERIFICATION_REPORT.md) for the full design & verification report.

---

## Quickstart

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"

# 1. Strict static type checking + 9 concurrency, isolation, repricing & crash-settlement tests
mypy --strict src tests app.py evals/live_eval.py
pytest -v

# 2. Launch the Interactive Incident Replay UI at http://127.0.0.1:8000
uvicorn app:app --reload

# 3. (Optional) Re-run live OpenRouter benchmark & explicit-rubric manual cart audit
cp .env.example .env  # add OPENROUTER_API_KEY
python evals/live_eval.py
```
