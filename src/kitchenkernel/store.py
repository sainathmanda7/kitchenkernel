from __future__ import annotations

import hashlib
import json
import sqlite3
import time
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from pathlib import Path
from typing import Any, Literal

from pydantic import BaseModel, Field

# Module-private sentinel so external callers cannot forge a TenantScope.
_SCOPE_CAPABILITY_TOKEN = object()

# Inbound WhatsApp reply_to links older than 6 hours are treated as stale
# to stop cooks replying to yesterday's message from another household.
REPLY_BINDING_TTL_SECONDS = 6 * 3600


class TenantBoundaryViolation(PermissionError):
    """Raised whenever an operation attempts to cross or forge a household boundary."""


class EventType(str, Enum):
    CYCLE_STARTED = "CycleStarted"
    PROPOSAL_CREATED = "ProposalCreated"
    GUARD_BLOCKED = "GuardBlocked"
    APPROVAL_VERIFIED = "ApprovalVerified"
    ORDER_DISPATCHED = "OrderDispatched"
    CYCLE_TERMINATED = "CycleTerminated"


class CycleStatus(str, Enum):
    STARTED = "STARTED"
    PROPOSED = "PROPOSED"
    APPROVAL_VERIFIED = "APPROVAL_VERIFIED"
    RECONCILING_UNKNOWN = "RECONCILING_UNKNOWN"
    PARTIALLY_FULFILLED_REPLAN_NEEDED = "PARTIALLY_FULFILLED_REPLAN_NEEDED"
    ORDER_CONFIRMED = "ORDER_CONFIRMED"
    ESCALATED_TO_HUMAN = "ESCALATED_TO_HUMAN"
    ABORTED_BUDGET_CAP = "ABORTED_BUDGET_CAP"
    ABORTED_PLANNER_ERROR = "ABORTED_PLANNER_ERROR"
    SAFE_DEFAULT_APPLIED = "SAFE_DEFAULT_APPLIED"


class CartItem(BaseModel):
    sku_name: str
    brand: str = "generic"
    qty: float = 1.0
    unit: str = "unit"
    price_paise: int = Field(ge=0)


class HouseholdManual(BaseModel):
    """Authoritative Household Operating Manual captured during onboarding."""

    tenant_id: str
    display_name: str
    address_hash: str
    dietary_tags: list[str] = Field(default_factory=list)
    severe_allergens: list[str] = Field(default_factory=list)
    blocked_brands: list[str] = Field(default_factory=list)
    daily_grocery_cap_paise: int = Field(default=100_000, gt=0)  # ₹1,000.00 default
    # 1 paise = 1,000 micro_paise; ₹1.50 = 150 paise = 150,000 micro_paise.
    max_cycle_llm_micro_paise: int = Field(default=150_000, gt=0)
    standing_menu: list[str] = Field(default_factory=list)
    pantry_items: dict[str, float] = Field(default_factory=dict)


class LedgerEvent(BaseModel):
    event_id: str
    tenant_id: str
    cycle_id: str
    seq_no: int
    schema_version: int = 1
    event_type: EventType
    payload: dict[str, Any]
    created_at_ts: float


class OrderExecutionRecord(BaseModel):
    tenant_id: str
    idempotency_key: str
    cycle_id: str
    proposal_digest: str
    amount_paise: int
    status: str
    provider_order_id: str | None = None
    created_at_ts: float
    updated_at_ts: float


class CycleState(BaseModel):
    """Deterministic projection rebuilt strictly from append-only ledger events."""

    tenant_id: str
    cycle_id: str
    status: CycleStatus = CycleStatus.STARTED
    proposal_version: int = 0
    active_proposal_digest: str | None = None
    active_proposal_sent_at: float | None = None
    active_proposal_total_paise: int = 0
    active_items: list[CartItem] = Field(default_factory=list)
    active_dishes: list[str] = Field(default_factory=list)
    llm_spent_micro_paise: int = 0
    steps_used: int = 0
    guard_blocks: list[dict[str, Any]] = Field(default_factory=list)
    provider_order_id: str | None = None
    idempotency_key: str | None = None
    terminal_reason: str | None = None
    handoff_packet: dict[str, Any] | None = None


@dataclass(frozen=True)
class TenantScope:
    """Unforgeable capability object proving ingress authorized access to one household."""

    tenant_id: str
    actor_role: Literal["family", "cook", "system", "chef_coach"]
    actor_id: str
    _token: object = field(repr=False, compare=False)

    def __post_init__(self) -> None:
        if self._token is not _SCOPE_CAPABILITY_TOKEN:
            raise TenantBoundaryViolation(
                "TenantScope cannot be instantiated directly; obtain it via IngressRouter."
            )
        if not self.tenant_id.strip():
            raise TenantBoundaryViolation("TenantScope requires a non-empty tenant_id.")


@dataclass(frozen=True)
class DisambiguationOption:
    """Non-PII quick-reply choice shown when a shared cook's household is ambiguous."""

    tenant_id: str
    button_label: str


@dataclass(frozen=True)
class IngressResult:
    scope: TenantScope | None
    needs_disambiguation: bool
    reason: str
    options: tuple[DisambiguationOption, ...] = ()


def hash_phone(phone: str) -> str:
    return hashlib.sha256(phone.strip().encode("utf-8")).hexdigest()[:24]


def replay_events(events: list[LedgerEvent]) -> CycleState:
    """Pure deterministic fold: rebuild any cycle's state from ledger events alone."""
    if not events:
        raise ValueError("Cannot replay an empty event stream.")

    first = events[0]
    state = CycleState(tenant_id=first.tenant_id, cycle_id=first.cycle_id)

    for ev in events:
        if ev.tenant_id != state.tenant_id or ev.cycle_id != state.cycle_id:
            raise TenantBoundaryViolation(
                f"Mixed tenant/cycle stream detected: expected {state.tenant_id}/{state.cycle_id}"
            )
        payload = ev.payload
        if ev.event_type == EventType.CYCLE_STARTED:
            state.status = CycleStatus.STARTED
        elif ev.event_type == EventType.PROPOSAL_CREATED:
            state.proposal_version += 1
            state.active_proposal_digest = str(payload["proposal_digest"])
            state.active_proposal_sent_at = float(payload["sent_at_ts"])
            state.active_proposal_total_paise = int(payload["total_paise"])
            state.active_items = [CartItem(**item) for item in payload.get("items", [])]
            state.active_dishes = [str(d) for d in payload.get("dishes", [])]
            state.llm_spent_micro_paise += int(payload.get("llm_cost_micro_paise", 0))
            state.steps_used += 1
            state.status = CycleStatus.PROPOSED
        elif ev.event_type == EventType.GUARD_BLOCKED:
            state.llm_spent_micro_paise += int(payload.get("llm_cost_micro_paise", 0))
            state.guard_blocks.append(
                {
                    "guard": str(payload.get("guard", "unknown")),
                    "code": str(payload.get("code", "BLOCKED")),
                    "detail": str(payload.get("detail", "")),
                    "seq_no": ev.seq_no,
                }
            )
        elif ev.event_type == EventType.APPROVAL_VERIFIED:
            state.status = CycleStatus.APPROVAL_VERIFIED
        elif ev.event_type == EventType.ORDER_DISPATCHED:
            state.idempotency_key = str(payload["idempotency_key"])
            if payload.get("provider_order_id") is not None:
                state.provider_order_id = str(payload["provider_order_id"])
            outcome = str(payload["outcome"])
            if outcome == "CONFIRMED":
                state.status = CycleStatus.ORDER_CONFIRMED
            elif outcome == "TIMEOUT_AFTER_DISPATCH":
                state.status = CycleStatus.RECONCILING_UNKNOWN
            elif outcome == "PARTIALLY_FULFILLED":
                state.status = CycleStatus.PARTIALLY_FULFILLED_REPLAN_NEEDED
        elif ev.event_type == EventType.CYCLE_TERMINATED:
            state.status = CycleStatus(str(payload["terminal_status"]))
            state.terminal_reason = str(payload.get("reason", ""))
            if isinstance(payload.get("handoff_packet"), dict):
                state.handoff_packet = payload["handoff_packet"]

    return state


class KitchenStore:
    """SQLite WAL store enforcing strict tenant scoping and BEGIN IMMEDIATE transactions."""

    def __init__(self, db_path: str | Path = "kitchenkernel.db") -> None:
        self.db_path = str(db_path)
        self._init_schema()

    def _connect(self) -> sqlite3.Connection:
        # isolation_level=None disables Python sqlite3's implicit DEFERRED transactions
        # so we explicitly control BEGIN IMMEDIATE and prevent lock-upgrade failures (SQLITE_BUSY).
        conn = sqlite3.connect(self.db_path, timeout=5.0, isolation_level=None)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA busy_timeout=5000;")
        conn.execute("PRAGMA foreign_keys=ON;")
        conn.execute("PRAGMA synchronous=NORMAL;")
        return conn

    @contextmanager
    def _write_tx(self) -> Iterator[sqlite3.Connection]:
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE;")
            yield conn
            if conn.in_transaction:
                conn.execute("COMMIT;")
        except Exception:
            if conn.in_transaction:
                conn.execute("ROLLBACK;")
            raise
        finally:
            conn.close()

    @contextmanager
    def _read_conn(self) -> Iterator[sqlite3.Connection]:
        conn = self._connect()
        try:
            yield conn
        finally:
            conn.close()

    def _init_schema(self) -> None:
        conn = self._connect()
        try:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS households (
                    tenant_id TEXT PRIMARY KEY,
                    manual_json TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS cook_assignments (
                    cook_phone_hash TEXT NOT NULL,
                    tenant_id TEXT NOT NULL,
                    nickname TEXT NOT NULL,
                    shift_start_hour INTEGER NOT NULL,
                    shift_end_hour INTEGER NOT NULL,
                    PRIMARY KEY (cook_phone_hash, tenant_id),
                    FOREIGN KEY (tenant_id) REFERENCES households(tenant_id)
                );

                CREATE TABLE IF NOT EXISTS outbound_messages (
                    msg_id TEXT PRIMARY KEY,
                    tenant_id TEXT NOT NULL,
                    cook_phone_hash TEXT NOT NULL,
                    sent_at_ts REAL NOT NULL,
                    FOREIGN KEY (tenant_id) REFERENCES households(tenant_id)
                );

                CREATE TABLE IF NOT EXISTS ledger_events (
                    event_id TEXT PRIMARY KEY,
                    tenant_id TEXT NOT NULL,
                    cycle_id TEXT NOT NULL,
                    seq_no INTEGER NOT NULL,
                    schema_version INTEGER NOT NULL DEFAULT 1,
                    event_type TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    created_at_ts REAL NOT NULL,
                    UNIQUE (tenant_id, cycle_id, seq_no),
                    FOREIGN KEY (tenant_id) REFERENCES households(tenant_id)
                );

                CREATE TRIGGER IF NOT EXISTS prevent_ledger_update
                BEFORE UPDATE ON ledger_events
                BEGIN
                    SELECT RAISE(ABORT, 'ledger_events is strictly append-only');
                END;

                CREATE TRIGGER IF NOT EXISTS prevent_ledger_delete
                BEFORE DELETE ON ledger_events
                BEGIN
                    SELECT RAISE(ABORT, 'ledger_events is strictly append-only');
                END;

                CREATE TABLE IF NOT EXISTS order_executions (
                    tenant_id TEXT NOT NULL,
                    idempotency_key TEXT NOT NULL,
                    cycle_id TEXT NOT NULL,
                    proposal_digest TEXT NOT NULL,
                    amount_paise INTEGER NOT NULL,
                    status TEXT NOT NULL,
                    provider_order_id TEXT,
                    created_at_ts REAL NOT NULL,
                    updated_at_ts REAL NOT NULL,
                    PRIMARY KEY (tenant_id, idempotency_key),
                    FOREIGN KEY (tenant_id) REFERENCES households(tenant_id)
                );
                """
            )
        finally:
            conn.close()

    @staticmethod
    def _assert_valid_scope(scope: TenantScope) -> None:
        if not isinstance(scope, TenantScope) or scope._token is not _SCOPE_CAPABILITY_TOKEN:
            raise TenantBoundaryViolation("Invalid or unverified TenantScope provided.")

    # --- Onboarding / Admin Setup (Pre-Execution) ---

    def upsert_household(self, manual: HouseholdManual) -> None:
        with self._write_tx() as conn:
            conn.execute(
                """
                INSERT INTO households (tenant_id, manual_json)
                VALUES (?, ?)
                ON CONFLICT(tenant_id) DO UPDATE SET manual_json = excluded.manual_json
                """,
                (manual.tenant_id, manual.model_dump_json()),
            )

    def assign_cook(
        self,
        cook_phone: str,
        tenant_id: str,
        nickname: str,
        shift_start_hour: int,
        shift_end_hour: int,
    ) -> str:
        phone_hash = hash_phone(cook_phone)
        with self._write_tx() as conn:
            conn.execute(
                """
                INSERT INTO cook_assignments (
                    cook_phone_hash, tenant_id, nickname, shift_start_hour, shift_end_hour
                )
                VALUES (?, ?, ?, ?, ?)
                ON CONFLICT(cook_phone_hash, tenant_id) DO UPDATE SET
                    nickname = excluded.nickname,
                    shift_start_hour = excluded.shift_start_hour,
                    shift_end_hour = excluded.shift_end_hour
                """,
                (phone_hash, tenant_id, nickname, shift_start_hour, shift_end_hour),
            )
        return phone_hash

    def record_outbound_cook_message(
        self,
        scope: TenantScope,
        msg_id: str,
        cook_phone: str,
        sent_at_ts: float | None = None,
    ) -> None:
        self._assert_valid_scope(scope)
        ts = time.time() if sent_at_ts is None else sent_at_ts
        with self._write_tx() as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO outbound_messages (msg_id, tenant_id, cook_phone_hash, sent_at_ts)
                VALUES (?, ?, ?, ?)
                """,
                (msg_id, scope.tenant_id, hash_phone(cook_phone), ts),
            )

    # --- Tenant-Scoped Reads & Writes ---

    def get_manual(self, scope: TenantScope) -> HouseholdManual:
        self._assert_valid_scope(scope)
        with self._read_conn() as conn:
            row = conn.execute(
                "SELECT manual_json FROM households WHERE tenant_id = ?",
                (scope.tenant_id,),
            ).fetchone()
        if row is None:
            raise TenantBoundaryViolation(f"Household not found for tenant {scope.tenant_id}")
        return HouseholdManual.model_validate_json(str(row["manual_json"]))

    def append_event(
        self,
        scope: TenantScope,
        cycle_id: str,
        event_type: EventType,
        payload: dict[str, Any],
        created_at_ts: float | None = None,
    ) -> LedgerEvent:
        self._assert_valid_scope(scope)
        ts = time.time() if created_at_ts is None else created_at_ts
        event_id = uuid.uuid4().hex
        payload_json = json.dumps(payload, sort_keys=True, separators=(",", ":"))

        with self._write_tx() as conn:
            row = conn.execute(
                """
                SELECT COALESCE(MAX(seq_no), 0) AS max_seq
                FROM ledger_events
                WHERE tenant_id = ? AND cycle_id = ?
                """,
                (scope.tenant_id, cycle_id),
            ).fetchone()
            next_seq = int(row["max_seq"]) + 1 if row is not None else 1
            conn.execute(
                """
                INSERT INTO ledger_events (
                    event_id, tenant_id, cycle_id, seq_no, schema_version,
                    event_type, payload_json, created_at_ts
                )
                VALUES (?, ?, ?, ?, 1, ?, ?, ?)
                """,
                (
                    event_id,
                    scope.tenant_id,
                    cycle_id,
                    next_seq,
                    event_type.value,
                    payload_json,
                    ts,
                ),
            )

        return LedgerEvent(
            event_id=event_id,
            tenant_id=scope.tenant_id,
            cycle_id=cycle_id,
            seq_no=next_seq,
            schema_version=1,
            event_type=event_type,
            payload=payload,
            created_at_ts=ts,
        )

    def get_events(self, scope: TenantScope, cycle_id: str) -> list[LedgerEvent]:
        self._assert_valid_scope(scope)
        with self._read_conn() as conn:
            rows = conn.execute(
                """
                SELECT event_id, tenant_id, cycle_id, seq_no, schema_version,
                       event_type, payload_json, created_at_ts
                FROM ledger_events
                WHERE tenant_id = ? AND cycle_id = ?
                ORDER BY seq_no ASC
                """,
                (scope.tenant_id, cycle_id),
            ).fetchall()

        events: list[LedgerEvent] = []
        for r in rows:
            events.append(
                LedgerEvent(
                    event_id=str(r["event_id"]),
                    tenant_id=str(r["tenant_id"]),
                    cycle_id=str(r["cycle_id"]),
                    seq_no=int(r["seq_no"]),
                    schema_version=int(r["schema_version"]),
                    event_type=EventType(str(r["event_type"])),
                    payload=dict(json.loads(str(r["payload_json"]))),
                    created_at_ts=float(r["created_at_ts"]),
                )
            )
        return events

    def get_cycle_state(self, scope: TenantScope, cycle_id: str) -> CycleState:
        events = self.get_events(scope, cycle_id)
        if not events:
            raise KeyError(f"No ledger events for tenant={scope.tenant_id} cycle={cycle_id}")
        return replay_events(events)

    def get_daily_confirmed_spend_paise(
        self, scope: TenantScope, day_start_ts: float
    ) -> int:
        self._assert_valid_scope(scope)
        with self._read_conn() as conn:
            row = conn.execute(
                """
                SELECT COALESCE(SUM(amount_paise), 0) AS total
                FROM order_executions
                WHERE tenant_id = ?
                  AND created_at_ts >= ?
                  AND status IN ('RESERVED', 'RECONCILING_UNKNOWN', 'ORDER_CONFIRMED', 'PARTIALLY_FULFILLED_REPLAN_NEEDED')
                """,
                (scope.tenant_id, day_start_ts),
            ).fetchone()
        return int(row["total"]) if row is not None else 0

    def reserve_order_execution(
        self,
        scope: TenantScope,
        cycle_id: str,
        proposal_digest: str,
        idempotency_key: str,
        amount_paise: int,
        now_ts: float | None = None,
    ) -> tuple[bool, OrderExecutionRecord]:
        """Atomically reserve an order slot under BEGIN IMMEDIATE.

        Returns (True, record) to the single winning caller and (False, existing_record)
        to all concurrent duplicates (e.g., simultaneous WhatsApp + App confirm taps).
        """
        self._assert_valid_scope(scope)
        ts = time.time() if now_ts is None else now_ts

        with self._write_tx() as conn:
            cursor = conn.execute(
                """
                INSERT OR IGNORE INTO order_executions (
                    tenant_id, idempotency_key, cycle_id, proposal_digest,
                    amount_paise, status, provider_order_id, created_at_ts, updated_at_ts
                )
                VALUES (?, ?, ?, ?, ?, 'RESERVED', NULL, ?, ?)
                """,
                (
                    scope.tenant_id,
                    idempotency_key,
                    cycle_id,
                    proposal_digest,
                    amount_paise,
                    ts,
                    ts,
                ),
            )
            acquired = cursor.rowcount == 1
            row = conn.execute(
                """
                SELECT tenant_id, idempotency_key, cycle_id, proposal_digest,
                       amount_paise, status, provider_order_id, created_at_ts, updated_at_ts
                FROM order_executions
                WHERE tenant_id = ? AND idempotency_key = ?
                """,
                (scope.tenant_id, idempotency_key),
            ).fetchone()

        assert row is not None
        record = OrderExecutionRecord(
            tenant_id=str(row["tenant_id"]),
            idempotency_key=str(row["idempotency_key"]),
            cycle_id=str(row["cycle_id"]),
            proposal_digest=str(row["proposal_digest"]),
            amount_paise=int(row["amount_paise"]),
            status=str(row["status"]),
            provider_order_id=(
                str(row["provider_order_id"]) if row["provider_order_id"] is not None else None
            ),
            created_at_ts=float(row["created_at_ts"]),
            updated_at_ts=float(row["updated_at_ts"]),
        )
        return acquired, record

    def update_order_execution(
        self,
        scope: TenantScope,
        idempotency_key: str,
        status: str,
        provider_order_id: str | None = None,
        amount_paise: int | None = None,
        now_ts: float | None = None,
    ) -> OrderExecutionRecord:
        self._assert_valid_scope(scope)
        ts = time.time() if now_ts is None else now_ts
        with self._write_tx() as conn:
            if amount_paise is not None:
                conn.execute(
                    """
                    UPDATE order_executions
                    SET status = ?,
                        provider_order_id = COALESCE(?, provider_order_id),
                        amount_paise = ?,
                        updated_at_ts = ?
                    WHERE tenant_id = ? AND idempotency_key = ?
                    """,
                    (status, provider_order_id, amount_paise, ts, scope.tenant_id, idempotency_key),
                )
            else:
                conn.execute(
                    """
                    UPDATE order_executions
                    SET status = ?,
                        provider_order_id = COALESCE(?, provider_order_id),
                        updated_at_ts = ?
                    WHERE tenant_id = ? AND idempotency_key = ?
                    """,
                    (status, provider_order_id, ts, scope.tenant_id, idempotency_key),
                )
            row = conn.execute(
                """
                SELECT tenant_id, idempotency_key, cycle_id, proposal_digest,
                       amount_paise, status, provider_order_id, created_at_ts, updated_at_ts
                FROM order_executions
                WHERE tenant_id = ? AND idempotency_key = ?
                """,
                (scope.tenant_id, idempotency_key),
            ).fetchone()

        if row is None:
            raise KeyError(f"Execution record missing for key={idempotency_key}")
        return OrderExecutionRecord(
            tenant_id=str(row["tenant_id"]),
            idempotency_key=str(row["idempotency_key"]),
            cycle_id=str(row["cycle_id"]),
            proposal_digest=str(row["proposal_digest"]),
            amount_paise=int(row["amount_paise"]),
            status=str(row["status"]),
            provider_order_id=(
                str(row["provider_order_id"]) if row["provider_order_id"] is not None else None
            ),
            created_at_ts=float(row["created_at_ts"]),
            updated_at_ts=float(row["updated_at_ts"]),
        )

    def get_order_execution(
        self, scope: TenantScope, idempotency_key: str
    ) -> OrderExecutionRecord | None:
        self._assert_valid_scope(scope)
        with self._read_conn() as conn:
            row = conn.execute(
                """
                SELECT tenant_id, idempotency_key, cycle_id, proposal_digest,
                       amount_paise, status, provider_order_id, created_at_ts, updated_at_ts
                FROM order_executions
                WHERE tenant_id = ? AND idempotency_key = ?
                """,
                (scope.tenant_id, idempotency_key),
            ).fetchone()
        if row is None:
            return None
        return OrderExecutionRecord(
            tenant_id=str(row["tenant_id"]),
            idempotency_key=str(row["idempotency_key"]),
            cycle_id=str(row["cycle_id"]),
            proposal_digest=str(row["proposal_digest"]),
            amount_paise=int(row["amount_paise"]),
            status=str(row["status"]),
            provider_order_id=(
                str(row["provider_order_id"]) if row["provider_order_id"] is not None else None
            ),
            created_at_ts=float(row["created_at_ts"]),
            updated_at_ts=float(row["updated_at_ts"]),
        )


class IngressRouter:
    """Sole authorized factory for TenantScope. Resolves shared-cook identity safely."""

    def __init__(self, store: KitchenStore) -> None:
        self._store = store

    def issue_family_scope(self, tenant_id: str, member_id: str) -> TenantScope:
        with self._store._read_conn() as conn:
            row = conn.execute(
                "SELECT 1 FROM households WHERE tenant_id = ?", (tenant_id,)
            ).fetchone()
        if row is None:
            raise TenantBoundaryViolation(f"Unknown household tenant_id={tenant_id}")
        return TenantScope(
            tenant_id=tenant_id,
            actor_role="family",
            actor_id=member_id,
            _token=_SCOPE_CAPABILITY_TOKEN,
        )

    def issue_system_scope(self, tenant_id: str) -> TenantScope:
        with self._store._read_conn() as conn:
            row = conn.execute(
                "SELECT 1 FROM households WHERE tenant_id = ?", (tenant_id,)
            ).fetchone()
        if row is None:
            raise TenantBoundaryViolation(f"Unknown household tenant_id={tenant_id}")
        return TenantScope(
            tenant_id=tenant_id,
            actor_role="system",
            actor_id="kitchenkernel",
            _token=_SCOPE_CAPABILITY_TOKEN,
        )

    def resolve_cook_ingress(
        self,
        cook_phone: str,
        reply_to_msg_id: str | None = None,
        selected_tenant_id: str | None = None,
        now_ts: float | None = None,
    ) -> IngressResult:
        """Resolve an inbound cook WhatsApp event into a TenantScope or unscoped disambiguation.

        Zero household names, menus, or dietary rules are loaded during disambiguation.
        """
        ts = time.time() if now_ts is None else now_ts
        phone_hash = hash_phone(cook_phone)

        with self._store._read_conn() as conn:
            assignments = conn.execute(
                """
                SELECT tenant_id, nickname, shift_start_hour, shift_end_hour
                FROM cook_assignments
                WHERE cook_phone_hash = ?
                ORDER BY shift_start_hour ASC
                """,
                (phone_hash,),
            ).fetchall()

            if not assignments:
                raise TenantBoundaryViolation("Unregistered cook phone number.")

            assigned_tenants = {str(r["tenant_id"]): str(r["nickname"]) for r in assignments}

            # 1. Explicit quick-reply button selection (e.g., [Flat 302 - Morning])
            if selected_tenant_id is not None:
                if selected_tenant_id not in assigned_tenants:
                    raise TenantBoundaryViolation(
                        f"Cook is not authorized for tenant_id={selected_tenant_id}"
                    )
                return IngressResult(
                    scope=TenantScope(
                        tenant_id=selected_tenant_id,
                        actor_role="cook",
                        actor_id=phone_hash,
                        _token=_SCOPE_CAPABILITY_TOKEN,
                    ),
                    needs_disambiguation=False,
                    reason="EXPLICIT_QUICK_REPLY_BUTTON",
                )

            # 2. If cook serves strictly one household, bind directly.
            if len(assignments) == 1:
                only_tenant = str(assignments[0]["tenant_id"])
                return IngressResult(
                    scope=TenantScope(
                        tenant_id=only_tenant,
                        actor_role="cook",
                        actor_id=phone_hash,
                        _token=_SCOPE_CAPABILITY_TOKEN,
                    ),
                    needs_disambiguation=False,
                    reason="SINGLE_HOUSEHOLD_COOK",
                )

            # 3. Shared cook replying to a recent outbound message (< 6h TTL).
            if reply_to_msg_id is not None:
                msg_row = conn.execute(
                    """
                    SELECT tenant_id, cook_phone_hash, sent_at_ts
                    FROM outbound_messages
                    WHERE msg_id = ?
                    """,
                    (reply_to_msg_id,),
                ).fetchone()
                if msg_row is not None:
                    msg_tenant = str(msg_row["tenant_id"])
                    msg_cook = str(msg_row["cook_phone_hash"])
                    age = ts - float(msg_row["sent_at_ts"])
                    if (
                        msg_cook == phone_hash
                        and msg_tenant in assigned_tenants
                        and 0 <= age <= REPLY_BINDING_TTL_SECONDS
                    ):
                        return IngressResult(
                            scope=TenantScope(
                                tenant_id=msg_tenant,
                                actor_role="cook",
                                actor_id=phone_hash,
                                _token=_SCOPE_CAPABILITY_TOKEN,
                            ),
                            needs_disambiguation=False,
                            reason="FRESH_REPLY_TO_BINDING",
                        )

        # 4. Shared cook with non-overlapping shift window check (local IST hour = UTC+5:30).
        ist_hour = (datetime.fromtimestamp(ts, tz=timezone.utc).hour * 60 + datetime.fromtimestamp(ts, tz=timezone.utc).minute + 330) // 60 % 24
        active_matches = [
            str(r["tenant_id"])
            for r in assignments
            if int(r["shift_start_hour"]) <= ist_hour < int(r["shift_end_hour"])
        ]
        if len(active_matches) == 1 and reply_to_msg_id is None:
            return IngressResult(
                scope=TenantScope(
                    tenant_id=active_matches[0],
                    actor_role="cook",
                    actor_id=phone_hash,
                    _token=_SCOPE_CAPABILITY_TOKEN,
                ),
                needs_disambiguation=False,
                reason="UNIQUE_ACTIVE_SHIFT_WINDOW",
            )

        # 5. Ambiguous (stale reply, overlapping shift, or off-shift): quarantine with zero tenant data.
        options = tuple(
            DisambiguationOption(
                tenant_id=str(r["tenant_id"]),
                button_label=str(r["nickname"]),
            )
            for r in assignments
        )
        return IngressResult(
            scope=None,
            needs_disambiguation=True,
            reason="SHARED_COOK_AMBIGUOUS_CONTEXT",
            options=options,
        )
