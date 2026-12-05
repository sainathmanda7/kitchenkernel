# KitchenKernel — Architectural Trade-Offs & Production Boundaries

This 1-page brief documents the deliberate engineering trade-offs behind KitchenKernel and what changes when moving from this verification core to a multi-node 20,000-household production deployment.

## 1. Structural Tenant Isolation: Capability Pattern vs. In-Process HMAC
- **Choice:** `TenantScope` is a frozen capability object with a module-private sentinel token, issued exclusively by `IngressRouter` and enforced statically via `mypy --strict`.
- **Why not in-process HMAC?** Inside a single Python monolith, signing a tenant ID with an in-process HMAC secret adds security theater—any attacker with process memory already holds the secret. The real failure mode is developer error (passing an unverified `tenant_id` string) and shared-cook inbound routing ambiguity.
- **Production Postgres Migration Path (RLS + PgBouncer Pitfall):** In a multi-service Postgres deployment, `KitchenStore` swaps to PostgreSQL with Row-Level Security (`CREATE POLICY tenant_iso ON ledger_events USING (tenant_id = current_setting('app.tenant_id'))`). Critical operational trap: under PgBouncer **transaction pooling**, you must always use `SET LOCAL app.tenant_id = ...` inside an explicit transaction (never session-level `SET`), otherwise pooled connections bleed tenant context across concurrent households.

## 2. Hybrid 6-Event Ledger vs. Pure Event Sourcing
- **Choice:** Relational master tables (`households`, `cook_assignments`, `outbound_messages`) paired with a lean 6-event append-only `ledger_events` table (`CycleStarted`, `ProposalCreated`, `GuardBlocked`, `ApprovalVerified`, `OrderDispatched`, `CycleTerminated`) protected by SQLite `BEFORE UPDATE/DELETE` triggers and `BEGIN IMMEDIATE` transactions.
- **Why not pure event sourcing everywhere?** Pure event sourcing over 18+ event types slows product iteration when household onboarding fields change weekly. Keeping master config relational while event-sourcing only the evening meal-to-order saga delivers 100% deterministic incident replay with minimal schema-evolution drag (`schema_version` column handles future v1 -> v2 upcasters).
- **Concurrency Note:** Python `sqlite3` defaults to `DEFERRED` transactions, which deadlock with `SQLITE_BUSY` on concurrent read-then-write bursts. Setting `isolation_level=None` with explicit `BEGIN IMMEDIATE` serializes write locks cleanly across concurrent OS threads (proven in `tests/test_invariants.py`).

## 3. Non-Idempotent Quick-Commerce Execution
- **Choice:** Storage-level `PRIMARY KEY (tenant_id, idempotency_key)` reservation before any external call, and **strictly zero blind retries** on `TIMEOUT_AFTER_DISPATCH`.
- **Why?** Indian quick-commerce partners rarely expose Stripe-grade idempotency lookup APIs, and surge/handling fees or item drops break fuzzy `(address, amount, time)` matching—causing naive retry loops to place duplicate orders. On timeout, the kernel locks `RECONCILING_UNKNOWN`, performs read-only reconciliation if unambiguous, and otherwise escalates to ops with the exact dispatch record. Late partial out-of-stock webhooks transition orders to `PARTIALLY_FULFILLED_REPLAN_NEEDED`.

## 4. Consumer-Trust Safety Gates (Zero-Friction Guardrails)
- **Compound Indian Allergen DAG:** Flat synonym lists miss real household risks (`hing -> wheat_flour -> gluten`, `pav bhaji masala -> onion/garlic`, `moongfali tel -> peanut`). The deterministic DAG enforces a **fail-closed** rule: uncataloged SKUs for severe-allergy households escalate to a human rather than auto-approving.
- **Mutated-Cart Approval Lock:** Unquoted WhatsApp `"ok"` works on unmutated `v1` carts (low friction), but the moment a cart mutates (`v2+`), unquoted `"ok"` is rejected to eliminate human-latency races—requiring a digest-bound tap.
- **Two-Tier Price Drift:** Upward drift within `min(3%, ₹25)` under the household cap is auto-absorbed so minor vegetable price moves don't nag families; larger jumps, cap breaches, or SKU substitutions void approval.

## 5. Conscious Non-Goals (Scope Cuts)
- **No WhatsApp / ASR / Payment Vendor SDKs:** Modeled as typed contracts and fault-injecting doubles so safety semantics are testable without vendor lock-in.
- **No Agent Frameworks:** Raw `httpx` + `AgentGovernor` guarantees pre-call budget reservation (`max_tokens=400`) and `try/finally` settlement even on HTTP crashes.
- **No Fake "20,000-Household SQLite Benchmark":** SQLite proves multi-threaded locking correctness locally; 200- and 20,000-household cost projections come strictly from live OpenRouter token traces.
