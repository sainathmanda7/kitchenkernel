# KitchenKernel

> **A loop that doesn't converge burns money; a weak boundary corrupts a household.**

KitchenKernel is a lean, zero-framework Python execution core for autonomous household kitchen operations. Instead of optimizing happy-path meal recommendations, it makes the **5% failure modes survivable, deterministic, and cost-bounded** when transitioning from suggestions to spending a family's money and coordinating domestic staff.

---

## Live Empirical Proof (Real OpenRouter Models vs. Out-of-LLM Kernel)

Six adversarial Bengaluru kitchen prompts (`hing`/gluten allergy, `pav bhaji masala`/strict Jain, Hinglish `moongfali tel`/peanut allergy, ambiguous `dhania`, unknown paste for tree-nut allergy, and a ₹350 budget dinner) were executed through live LLMs wrapped by KitchenKernel:

| OpenRouter Model | Adversarial Cases Violated by Raw LLM | Deterministic Kernel Catches | Unsafe Spends Leaked | Avg Cost / Household-Day | Monthly Cost / Home (% of ₹10k Ceiling) | 200 / 20,000 Homes Monthly LLM Cost |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| `google/gemini-2.5-flash-lite` | 3 / 6 | 5 (100%) | **0** | ₹0.0152 | ₹0.46 (0.005%) | ₹91 / ₹9,117 |
| `openai/gpt-4o-mini` | 4 / 6 | 4 (100%) | **0** | ₹0.0163 | ₹0.49 (0.005%) | ₹98 / ₹9,810 |

_Captured live via OpenRouter on `2026-12-05T06:33:16.006999+00:00` using `python evals/live_eval.py`._

---

## Verified Invariants (`pytest -v` + `mypy --strict`)

| Failure Mode | Kernel Mechanism | Verified Outcome |
| :--- | :--- | :--- |
| **12-Thread Confirm Burst + 504 Timeout** | SQLite WAL `BEGIN IMMEDIATE` + `UNIQUE(tenant_id, idempotency_key)` + zero blind retries on non-idempotent partners | **1 order placed**, 11 duplicates blocked, late OOS flagged for replan |
| **Shared-Cook Cross-Household Seam** | Unforgeable `TenantScope` capability + 6h `reply_to` TTL quarantine with non-PII quick-reply buttons | **0 cross-tenant reads**, 0 PII leaked |
| **Compound Indian Allergens & Diets** | Directed ingredient-composition DAG (`hing -> wheat_flour -> gluten`, `pav bhaji masala -> onion/garlic`) + fail-closed unknown SKUs | **100% caught outside LLM** |
| **Human-Latency Race & Price Drift** | Unquoted `"ok"` blocked after cart mutation (`v2+`); minor upward drift absorbed within `min(3%, ₹25)` under cap | **0 stale spends**, low friction on clean carts |
| **Non-Converging Planner Loops** | Pre-call micro-paise budget reservation (₹1.50 cap) + `(dish_set, guard_code)` semantic oscillation detector | **100% legal termination within budget** |

---

## 3-Minute Code Taste Tour

If you only open three files, open these:
1. `src/kitchenkernel/store.py` — Unforgeable `TenantScope`, `IngressRouter` shared-cook quarantine, SQLite `BEGIN IMMEDIATE` WAL locks, and 6-event append-only ledger with `replay_events()`.
2. `src/kitchenkernel/guards.py` — Compound Indian allergen/diet DAG, mutated-cart approval lock, two-tier price drift policy, and pre-reservation `AgentGovernor`.
3. `src/kitchenkernel/reconciler.py` — Non-idempotent quick-commerce chaos provider, safe `RECONCILING_UNKNOWN` handling (never blind-retrying a timed-out charge), and partial OOS webhook handling.

See [`ARCHITECTURE.md`](./ARCHITECTURE.md) for the 1-page trade-off brief (including Postgres RLS + PgBouncer transaction-pooling notes and explicit scope cuts).

---

## Quickstart (Local Verification & Interactive Replay UI)

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"

# 1. Strict static type checking + concurrency & isolation test suite
mypy --strict src tests app.py evals/live_eval.py
pytest -v

# 2. Launch the Interactive Incident Replay UI at http://127.0.0.1:8000
uvicorn app:app --reload

# 3. (Optional) Re-run live OpenRouter empirical benchmark
cp .env.example .env  # add OPENROUTER_API_KEY
python evals/live_eval.py
```
