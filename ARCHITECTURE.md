# KitchenKernel — Architectural Trade-Offs & Production Boundaries

This 1-page brief documents the deliberate engineering trade-offs behind KitchenKernel and what changes when migrating this verification core to a multi-node production deployment.

## 1. Household Isolation: Runtime Capability Pattern vs. In-Process HMAC
- **Choice:** `TenantScope` is a frozen capability object constructed exclusively by `IngressRouter` using a module-private sentinel token checked at runtime (`tests/test_invariants.py`), while `mypy --strict` ensures every store call accepts a typed `TenantScope` rather than a raw string.
- **Why not in-process HMAC?** Inside a single Python process, HMAC signing adds security theater without closing a real threat model (any attacker with arbitrary process memory already holds the secret). The in-process capability pattern prevents accidental cross-tenant developer bugs; in production, the hard enforcement boundary is the database.
- **Shared-Cook Assumption:** The shared-cook WhatsApp seam (one cook serving multiple apartments on one phone) is modeled as an operational hypothesis to validate against real household staffing data, not a documented internal fact.
- **Production PostgreSQL Migration (RLS Hardening + PgBouncer Pitfall):**
  - Replace `KitchenStore` behind the same interface with PostgreSQL Row-Level Security (`USING (tenant_id = current_setting('app.tenant_id', true))`).
  - **Mandatory RLS Hardening:** The application database role must **not** own the tables (or tables must enable `FORCE ROW LEVEL SECURITY`) and the role must have `NOBYPASSRLS`; otherwise PostgreSQL silently skips RLS checks.
  - **PgBouncer Transaction-Pooling Trap:** Under PgBouncer `pool_mode = transaction`, tenant context must always be bound via transaction-scoped `SET LOCAL app.tenant_id = $1` inside an explicit transaction block—never session-level `SET`, which leaks tenant state across pooled household requests.

## 2. Hybrid 6-Event Ledger vs. Pure Event Sourcing
- **Choice:** Relational master tables (`households`, `cook_assignments`, `outbound_messages`) paired with a lean 6-event append-only `ledger_events` table (`CycleStarted`, `ProposalCreated`, `GuardBlocked`, `ApprovalVerified`, `OrderDispatched`, `CycleTerminated`) protected by SQLite `BEFORE UPDATE/DELETE` triggers.
- **Why not pure event sourcing everywhere?** Pure event sourcing over 18+ event types slows product iteration when household onboarding fields change weekly. Keeping master config relational while event-sourcing only the evening execution saga delivers deterministic incident replay with minimal migration drag (`schema_version` supports future v1 -> v2 upcasters).
- **Concurrency Fix (`BEGIN IMMEDIATE`):** Python `sqlite3` defaults to `DEFERRED` transactions, which fail immediately with lock-upgrade failures (`SQLITE_BUSY`) under concurrent read-then-write bursts. Disabling implicit transactions (`isolation_level=None`) and issuing explicit `BEGIN IMMEDIATE` serializes write locks cleanly across concurrent OS threads.

## 3. Non-Idempotent Quick-Commerce Execution
- **Choice:** Storage-level `PRIMARY KEY (tenant_id, idempotency_key)` reservation before external dispatch, and **strictly zero blind retries** on `TIMEOUT_AFTER_DISPATCH`.
- **Why?** Indian quick-commerce partners rarely expose Stripe-grade idempotency APIs, and surge fees or out-of-stock item drops break fuzzy `(address, amount, time)` lookups—causing naive retries to double-order. On timeout, the kernel locks `RECONCILING_UNKNOWN`, performs read-only reconciliation only if unambiguous, and otherwise escalates with the exact dispatch record. Late partial OOS webhooks transition orders to `PARTIALLY_FULFILLED_REPLAN_NEEDED`.

## 4. Consumer-Trust Safety Gates
- **Conservative "May Contain" Compound Allergen DAG:** Brand formulas vary across Indian masalas (not every pav bhaji masala contains onion/garlic). The DAG encodes conservative "may contain" composition rules (`hing -> wheat_flour -> gluten`, `pav bhaji masala -> onion/garlic`, `moongfali tel -> peanut`), normalizes `snake_case`/`kebab-case` LLM outputs, and fails closed on uncataloged SKUs for severe-allergy households.
- **Why Accept Bare `"ok"` on Unmutated `v1` Carts?** Requiring swipe-to-reply or app taps on every routine evening cart hurts consumer retention. Bare `"ok"` is accepted **only** on unmutated `v1` proposals whose timestamp follows dispatch, and spend exposure remains strictly bounded by both the household's daily grocery cap and the two-tier drift tolerance (`min(3%, ₹25)`). Any cart mutation (`v2+`) rejects bare `"ok"` and requires a digest-bound tap.

## 5. Conscious Non-Goals (Scope Cuts)
- **No WhatsApp / ASR / Payment Vendor SDKs:** Modeled as typed contracts and fault-injecting doubles so invariants are testable independently.
- **No Agent Frameworks:** Raw `httpx` + `AgentGovernor` guarantees pre-call worst-case micro-paise reservation (`max_tokens=400`) and `try/finally` fallback settlement even on HTTP crashes (`test_http_crash_budget_settlement_and_fallback_cap`).
- **No Fake "20,000-Household SQLite Load Claim":** SQLite validates multi-threaded locking correctness locally; 200- and 20,000-household figures are strictly linear cost projections assuming 1 cycle/household-day (30 cycles/month).
