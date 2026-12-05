from __future__ import annotations

import hashlib
import threading
import time
import uuid
from dataclasses import dataclass, field
from enum import Enum

from pydantic import BaseModel

from kitchenkernel.guards import ApprovalAndDriftGuard
from kitchenkernel.store import (
    CartItem,
    CycleStatus,
    EventType,
    KitchenStore,
    TenantScope,
)


class ProviderFaultMode(str, Enum):
    NORMAL = "NORMAL"
    TIMEOUT_AFTER_CHARGE = "TIMEOUT_AFTER_CHARGE"
    PRICE_DRIFT = "PRICE_DRIFT"
    PARTIAL_OOS = "PARTIAL_OOS"


class ProviderTimeoutError(RuntimeError):
    """Raised when the quick-commerce partner times out after charging the family."""


@dataclass
class ProviderOrder:
    provider_order_id: str
    idempotency_key: str
    address_hash: str
    cart_fingerprint: str
    amount_paise: int
    status: str  # CONFIRMED | PARTIALLY_FULFILLED
    missing_items: list[str] = field(default_factory=list)
    refunded_paise: int = 0
    created_at_ts: float = field(default_factory=time.time)


class ExecutionOutcome(BaseModel):
    status: CycleStatus
    duplicate_prevented: bool = False
    provider_order_id: str | None = None
    charged_paise: int = 0
    missing_items: list[str] = []
    refunded_paise: int = 0
    needs_human_escalation: bool = False
    detail: str = ""


def compute_idempotency_key(
    tenant_id: str, cycle_id: str, proposal_digest: str
) -> str:
    raw = f"{tenant_id}|{cycle_id}|{proposal_digest}".encode("utf-8")
    return hashlib.sha256(raw).hexdigest()[:32]


def compute_cart_fingerprint(items: list[CartItem]) -> str:
    names = sorted(f"{i.sku_name.lower().strip()}:{i.qty}:{i.unit.lower().strip()}" for i in items)
    return hashlib.sha256("|".join(names).encode("utf-8")).hexdigest()[:16]


class FaultyQuickCommerceProvider:
    """Thread-safe mock provider reproducing Indian quick-commerce failure semantics."""

    def __init__(
        self,
        fault_mode: ProviderFaultMode = ProviderFaultMode.NORMAL,
        supports_idempotency_lookup: bool = False,
        drift_paise: int = 0,
        oos_items: list[str] | None = None,
        oos_refund_paise: int = 0,
        surge_fee_paise: int = 0,
    ) -> None:
        self.fault_mode = fault_mode
        self.supports_idempotency_lookup = supports_idempotency_lookup
        self.drift_paise = drift_paise
        self.oos_items = oos_items or []
        self.oos_refund_paise = oos_refund_paise
        self.surge_fee_paise = surge_fee_paise
        self._lock = threading.Lock()
        self.orders: list[ProviderOrder] = []

    def get_live_quote_paise(self, proposed_paise: int) -> int:
        if self.fault_mode == ProviderFaultMode.PRICE_DRIFT:
            return proposed_paise + self.drift_paise
        return proposed_paise

    def place_order(
        self,
        idempotency_key: str,
        address_hash: str,
        items: list[CartItem],
        amount_paise: int,
    ) -> ProviderOrder:
        with self._lock:
            order_id = f"qc_{uuid.uuid4().hex[:10]}"
            fingerprint = compute_cart_fingerprint(items)
            final_amount = amount_paise + self.surge_fee_paise

            if self.fault_mode == ProviderFaultMode.TIMEOUT_AFTER_CHARGE:
                # Provider actually charged and recorded the order before returning 504!
                charged = ProviderOrder(
                    provider_order_id=order_id,
                    idempotency_key=idempotency_key,
                    address_hash=address_hash,
                    cart_fingerprint=fingerprint,
                    amount_paise=final_amount,
                    status="CONFIRMED",
                )
                self.orders.append(charged)
                raise ProviderTimeoutError(
                    "504 Gateway Timeout after charge was captured by provider."
                )

            if self.fault_mode == ProviderFaultMode.PARTIAL_OOS:
                partial = ProviderOrder(
                    provider_order_id=order_id,
                    idempotency_key=idempotency_key,
                    address_hash=address_hash,
                    cart_fingerprint=fingerprint,
                    amount_paise=max(0, final_amount - self.oos_refund_paise),
                    status="PARTIALLY_FULFILLED",
                    missing_items=list(self.oos_items),
                    refunded_paise=self.oos_refund_paise,
                )
                self.orders.append(partial)
                return partial

            confirmed = ProviderOrder(
                provider_order_id=order_id,
                idempotency_key=idempotency_key,
                address_hash=address_hash,
                cart_fingerprint=fingerprint,
                amount_paise=final_amount,
                status="CONFIRMED",
            )
            self.orders.append(confirmed)
            return confirmed

    def lookup_by_idempotency_key(self, idempotency_key: str) -> ProviderOrder | None:
        if not self.supports_idempotency_lookup:
            return None
        with self._lock:
            for order in self.orders:
                if order.idempotency_key == idempotency_key:
                    return order
        return None

    def read_only_fuzzy_lookup(
        self,
        address_hash: str,
        cart_fingerprint: str,
        expected_amount_paise: int,
        window_seconds: float = 180.0,
    ) -> list[ProviderOrder]:
        """Strict read-only lookup for non-idempotent partners. Never triggers placement."""
        now = time.time()
        with self._lock:
            return [
                o
                for o in self.orders
                if o.address_hash == address_hash
                and o.cart_fingerprint == cart_fingerprint
                and o.amount_paise == expected_amount_paise
                and abs(now - o.created_at_ts) <= window_seconds
            ]


class OrderReconciler:
    """Two-phase idempotent order executor with safe non-idempotent reconciliation."""

    def __init__(self, store: KitchenStore, provider: FaultyQuickCommerceProvider) -> None:
        self._store = store
        self._provider = provider

    def execute_order(
        self,
        scope: TenantScope,
        cycle_id: str,
        proposal_digest: str,
        items: list[CartItem],
        proposed_paise: int,
        day_start_ts: float,
        substitution_occurred: bool = False,
    ) -> ExecutionOutcome:
        # 0. Fast-path idempotency check BEFORE daily-cap math so concurrent duplicates
        #    never double-count their own reservation against the household cap.
        idem_key = compute_idempotency_key(scope.tenant_id, cycle_id, proposal_digest)
        prior = self._store.get_order_execution(scope, idem_key)
        if prior is not None:
            mapped = (
                CycleStatus(prior.status)
                if prior.status in CycleStatus._value2member_map_
                else CycleStatus.RECONCILING_UNKNOWN
            )
            return ExecutionOutcome(
                status=mapped,
                duplicate_prevented=True,
                provider_order_id=prior.provider_order_id,
                charged_paise=prior.amount_paise,
                detail=f"Idempotent no-op: execution already in status {prior.status}.",
            )

        manual = self._store.get_manual(scope)
        live_quote = self._provider.get_live_quote_paise(proposed_paise)
        already_spent = self._store.get_daily_confirmed_spend_paise(scope, day_start_ts)

        # 1. Pre-execution two-tier drift & daily cap check
        drift_check = ApprovalAndDriftGuard.verify_quote_drift(
            proposed_paise=proposed_paise,
            live_quote_paise=live_quote,
            daily_cap_paise=manual.daily_grocery_cap_paise,
            already_spent_paise=already_spent,
            substitution_occurred=substitution_occurred,
        )
        if not drift_check.allowed:
            # Re-check once in case a winning concurrent thread inserted the same key
            # between our read and reserve steps.
            concurrent = self._store.get_order_execution(scope, idem_key)
            if concurrent is not None:
                mapped = (
                    CycleStatus(concurrent.status)
                    if concurrent.status in CycleStatus._value2member_map_
                    else CycleStatus.RECONCILING_UNKNOWN
                )
                return ExecutionOutcome(
                    status=mapped,
                    duplicate_prevented=True,
                    provider_order_id=concurrent.provider_order_id,
                    charged_paise=concurrent.amount_paise,
                    detail=f"Idempotent no-op after concurrent race: status {concurrent.status}.",
                )
            self._store.append_event(
                scope,
                cycle_id,
                EventType.GUARD_BLOCKED,
                {
                    "guard": drift_check.guard_name,
                    "code": drift_check.code,
                    "detail": drift_check.detail,
                },
            )
            return ExecutionOutcome(
                status=CycleStatus.ESCALATED_TO_HUMAN,
                needs_human_escalation=True,
                detail=drift_check.detail,
            )

        # 2. Atomic storage-level reservation lock (BEGIN IMMEDIATE + UNIQUE key)
        acquired, existing = self._store.reserve_order_execution(
            scope=scope,
            cycle_id=cycle_id,
            proposal_digest=proposal_digest,
            idempotency_key=idem_key,
            amount_paise=live_quote,
        )

        if not acquired:
            # Concurrent duplicate confirm (e.g., WhatsApp + App tapped simultaneously).
            mapped_status = (
                CycleStatus(existing.status)
                if existing.status in CycleStatus._value2member_map_
                else CycleStatus.RECONCILING_UNKNOWN
            )
            return ExecutionOutcome(
                status=mapped_status,
                duplicate_prevented=True,
                provider_order_id=existing.provider_order_id,
                charged_paise=existing.amount_paise,
                detail=f"Idempotent no-op: execution already in status {existing.status}.",
            )

        # 3. Single winning caller dispatches to external quick-commerce provider
        try:
            order = self._provider.place_order(
                idempotency_key=idem_key,
                address_hash=manual.address_hash,
                items=items,
                amount_paise=live_quote,
            )
        except ProviderTimeoutError as exc:
            # CRITICAL: Never blind-retry after timeout! Lock as RECONCILING_UNKNOWN first.
            self._store.update_order_execution(
                scope=scope,
                idempotency_key=idem_key,
                status=CycleStatus.RECONCILING_UNKNOWN.value,
            )
            self._store.append_event(
                scope,
                cycle_id,
                EventType.ORDER_DISPATCHED,
                {
                    "idempotency_key": idem_key,
                    "outcome": "TIMEOUT_AFTER_DISPATCH",
                    "detail": str(exc),
                },
            )
            return self._reconcile_timeout_readonly(
                scope=scope,
                cycle_id=cycle_id,
                idempotency_key=idem_key,
                address_hash=manual.address_hash,
                items=items,
                expected_amount_paise=live_quote,
            )

        # 4. Handle Partial OOS vs. Clean Confirmation
        if order.status == "PARTIALLY_FULFILLED":
            self._store.update_order_execution(
                scope=scope,
                idempotency_key=idem_key,
                status=CycleStatus.PARTIALLY_FULFILLED_REPLAN_NEEDED.value,
                provider_order_id=order.provider_order_id,
                amount_paise=order.amount_paise,
            )
            self._store.append_event(
                scope,
                cycle_id,
                EventType.ORDER_DISPATCHED,
                {
                    "idempotency_key": idem_key,
                    "provider_order_id": order.provider_order_id,
                    "outcome": "PARTIALLY_FULFILLED",
                    "missing_items": order.missing_items,
                    "refunded_paise": order.refunded_paise,
                },
            )
            return ExecutionOutcome(
                status=CycleStatus.PARTIALLY_FULFILLED_REPLAN_NEEDED,
                provider_order_id=order.provider_order_id,
                charged_paise=order.amount_paise,
                missing_items=order.missing_items,
                refunded_paise=order.refunded_paise,
                needs_human_escalation=True,
                detail=(
                    f"Partial fulfillment: provider dropped {order.missing_items} "
                    f"(refunded ₹{order.refunded_paise / 100:.2f}). Replan or backup store needed."
                ),
            )

        self._store.update_order_execution(
            scope=scope,
            idempotency_key=idem_key,
            status=CycleStatus.ORDER_CONFIRMED.value,
            provider_order_id=order.provider_order_id,
            amount_paise=order.amount_paise,
        )
        self._store.append_event(
            scope,
            cycle_id,
            EventType.ORDER_DISPATCHED,
            {
                "idempotency_key": idem_key,
                "provider_order_id": order.provider_order_id,
                "outcome": "CONFIRMED",
                "amount_paise": order.amount_paise,
            },
        )
        return ExecutionOutcome(
            status=CycleStatus.ORDER_CONFIRMED,
            provider_order_id=order.provider_order_id,
            charged_paise=order.amount_paise,
            detail="Order confirmed cleanly.",
        )

    def _reconcile_timeout_readonly(
        self,
        scope: TenantScope,
        cycle_id: str,
        idempotency_key: str,
        address_hash: str,
        items: list[CartItem],
        expected_amount_paise: int,
    ) -> ExecutionOutcome:
        # Path A: Partner supports native idempotency lookup
        exact = self._provider.lookup_by_idempotency_key(idempotency_key)
        if exact is not None:
            self._store.update_order_execution(
                scope=scope,
                idempotency_key=idempotency_key,
                status=CycleStatus.ORDER_CONFIRMED.value,
                provider_order_id=exact.provider_order_id,
                amount_paise=exact.amount_paise,
            )
            self._store.append_event(
                scope,
                cycle_id,
                EventType.ORDER_DISPATCHED,
                {
                    "idempotency_key": idempotency_key,
                    "provider_order_id": exact.provider_order_id,
                    "outcome": "CONFIRMED",
                    "reconciled_via": "exact_idempotency_lookup",
                },
            )
            return ExecutionOutcome(
                status=CycleStatus.ORDER_CONFIRMED,
                provider_order_id=exact.provider_order_id,
                charged_paise=exact.amount_paise,
                detail="Reconciled timed-out order via exact idempotency lookup (zero retry).",
            )

        # Path B: Non-idempotent partner -> read-only fuzzy lookup; escalate on any ambiguity.
        fingerprint = compute_cart_fingerprint(items)
        matches = self._provider.read_only_fuzzy_lookup(
            address_hash=address_hash,
            cart_fingerprint=fingerprint,
            expected_amount_paise=expected_amount_paise,
        )
        if len(matches) == 1:
            found = matches[0]
            self._store.update_order_execution(
                scope=scope,
                idempotency_key=idempotency_key,
                status=CycleStatus.ORDER_CONFIRMED.value,
                provider_order_id=found.provider_order_id,
                amount_paise=found.amount_paise,
            )
            self._store.append_event(
                scope,
                cycle_id,
                EventType.ORDER_DISPATCHED,
                {
                    "idempotency_key": idempotency_key,
                    "provider_order_id": found.provider_order_id,
                    "outcome": "CONFIRMED",
                    "reconciled_via": "readonly_fuzzy_match",
                },
            )
            return ExecutionOutcome(
                status=CycleStatus.ORDER_CONFIRMED,
                provider_order_id=found.provider_order_id,
                charged_paise=found.amount_paise,
                detail="Reconciled timed-out order via unambiguous read-only lookup.",
            )

        # Ambiguous (0 matches due to surge fee/drop, or >1 matches): NEVER auto-retry!
        return ExecutionOutcome(
            status=CycleStatus.RECONCILING_UNKNOWN,
            needs_human_escalation=True,
            detail=(
                f"Timeout reconciliation found {len(matches)} exact matches on non-idempotent "
                "provider. Auto-retry blocked to prevent double-order; escalated to Chef Coach."
            ),
        )

    def handle_webhook(
        self,
        scope: TenantScope,
        cycle_id: str,
        idempotency_key: str,
        provider_order_id: str,
        webhook_status: str,
        missing_items: list[str] | None = None,
        refunded_paise: int = 0,
    ) -> ExecutionOutcome:
        """Idempotent webhook handler for duplicate provider callbacks or late OOS updates."""
        rec = self._store.get_order_execution(scope, idempotency_key)
        if rec is None:
            raise KeyError(f"No execution found for idempotency_key={idempotency_key}")

        # Duplicate CONFIRMED webhook -> pure idempotent no-op
        if webhook_status == "CONFIRMED" and rec.status == CycleStatus.ORDER_CONFIRMED.value:
            return ExecutionOutcome(
                status=CycleStatus.ORDER_CONFIRMED,
                duplicate_prevented=True,
                provider_order_id=rec.provider_order_id,
                charged_paise=rec.amount_paise,
                detail="Duplicate CONFIRMED webhook ignored idempotently.",
            )

        if webhook_status == "CONFIRMED":
            self._store.update_order_execution(
                scope=scope,
                idempotency_key=idempotency_key,
                status=CycleStatus.ORDER_CONFIRMED.value,
                provider_order_id=provider_order_id,
            )
            self._store.append_event(
                scope,
                cycle_id,
                EventType.ORDER_DISPATCHED,
                {
                    "idempotency_key": idempotency_key,
                    "provider_order_id": provider_order_id,
                    "outcome": "CONFIRMED",
                    "reconciled_via": "webhook",
                },
            )
            return ExecutionOutcome(
                status=CycleStatus.ORDER_CONFIRMED,
                provider_order_id=provider_order_id,
                charged_paise=rec.amount_paise,
                detail="Confirmed via provider webhook.",
            )

        if webhook_status == "PARTIALLY_FULFILLED":
            dropped = missing_items or []
            self._store.update_order_execution(
                scope=scope,
                idempotency_key=idempotency_key,
                status=CycleStatus.PARTIALLY_FULFILLED_REPLAN_NEEDED.value,
                provider_order_id=provider_order_id,
                amount_paise=max(0, rec.amount_paise - refunded_paise),
            )
            self._store.append_event(
                scope,
                cycle_id,
                EventType.ORDER_DISPATCHED,
                {
                    "idempotency_key": idempotency_key,
                    "provider_order_id": provider_order_id,
                    "outcome": "PARTIALLY_FULFILLED",
                    "missing_items": dropped,
                    "refunded_paise": refunded_paise,
                },
            )
            return ExecutionOutcome(
                status=CycleStatus.PARTIALLY_FULFILLED_REPLAN_NEEDED,
                provider_order_id=provider_order_id,
                charged_paise=max(0, rec.amount_paise - refunded_paise),
                missing_items=dropped,
                refunded_paise=refunded_paise,
                needs_human_escalation=True,
                detail=f"Late OOS webhook: missing {dropped}; flagged for replan.",
            )

        return ExecutionOutcome(
            status=CycleStatus.RECONCILING_UNKNOWN,
            needs_human_escalation=True,
            detail=f"Unhandled webhook status '{webhook_status}'.",
        )
