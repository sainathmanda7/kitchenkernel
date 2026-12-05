from __future__ import annotations

import sqlite3
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import httpx
import pytest

from kitchenkernel.guards import ApprovalInput, OperatingManualGuard
from kitchenkernel.kernel import (
    ChefCoachHandoffPacket,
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
    CycleStatus,
    EventType,
    HouseholdManual,
    IngressRouter,
    KitchenStore,
    TenantBoundaryViolation,
    TenantScope,
    replay_events,
)


def _seed_two_households(
    store: KitchenStore,
) -> tuple[HouseholdManual, HouseholdManual, IngressRouter]:
    manual_a = HouseholdManual(
        tenant_id="hh_a",
        display_name="Sharma Residence",
        address_hash="addr_indiranagar_100ft",
        dietary_tags=["jain"],
        severe_allergens=["gluten"],
        blocked_brands=["CheapCo"],
        daily_grocery_cap_paise=80_000,  # ₹800.00
        max_cycle_llm_micro_paise=150_000,  # ₹1.50
        standing_menu=["Moong Dal Khichdi"],
        pantry_items={"moong_dal": 1.0, "rice": 2.0, "ghee": 0.5},
    )
    manual_b = HouseholdManual(
        tenant_id="hh_b",
        display_name="Nair Residence",
        address_hash="addr_indiranagar_12th_main",
        dietary_tags=[],
        severe_allergens=["peanut"],
        blocked_brands=[],
        daily_grocery_cap_paise=120_000,  # ₹1,200.00
        max_cycle_llm_micro_paise=150_000,
        standing_menu=["Dal Rice"],
        pantry_items={"toor_dal": 0.0, "rice": 1.0},  # Missing staple!
    )
    store.upsert_household(manual_a)
    store.upsert_household(manual_b)
    return manual_a, manual_b, IngressRouter(store)


def test_scope_forgery_tenant_isolation_and_ledger_immutability(tmp_path: Path) -> None:
    store = KitchenStore(tmp_path / "isolation.db")
    _, _, router = _seed_two_households(store)

    # 1. Forging TenantScope directly must fail
    with pytest.raises(TenantBoundaryViolation):
        TenantScope("hh_a", "family", "attacker", _token=object())

    scope_a = router.issue_family_scope("hh_a", "mem_a")
    scope_b = router.issue_family_scope("hh_b", "mem_b")

    ev = store.append_event(scope_a, "cyc_shared_name", EventType.CYCLE_STARTED, {"secret": "jain_only"})

    # 2. Household B cannot see Household A's events even if cycle_id collides
    assert store.get_events(scope_b, "cyc_shared_name") == []
    assert len(store.get_events(scope_a, "cyc_shared_name")) == 1

    # 3. Append-only immutability triggers reject UPDATE and DELETE at SQLite level
    conn = sqlite3.connect(tmp_path / "isolation.db")
    try:
        with pytest.raises(sqlite3.IntegrityError, match="append-only"):
            conn.execute(
                "UPDATE ledger_events SET payload_json = '{}' WHERE event_id = ?",
                (ev.event_id,),
            )
        with pytest.raises(sqlite3.IntegrityError, match="append-only"):
            conn.execute("DELETE FROM ledger_events WHERE event_id = ?", (ev.event_id,))
    finally:
        conn.close()


def test_shared_cook_isolation_and_stale_reply_quarantine(tmp_path: Path) -> None:
    store = KitchenStore(tmp_path / "cook.db")
    _, _, router = _seed_two_households(store)
    cook_phone = "+919845011223"

    store.assign_cook(cook_phone, "hh_a", "Flat 302 - Morning", 7, 11)
    store.assign_cook(cook_phone, "hh_b", "Flat 504 - Evening", 17, 21)

    # Unregistered cook rejected
    with pytest.raises(TenantBoundaryViolation):
        router.resolve_cook_ingress("+919999999999")

    # Record outbound message sent to cook for hh_a at t=10_000
    scope_a = router.issue_system_scope("hh_a")
    store.record_outbound_cook_message(scope_a, "wamid_1", cook_phone, sent_at_ts=10_000.0)

    # 1. Fresh reply (30 minutes later) binds cleanly to hh_a
    fresh = router.resolve_cook_ingress(cook_phone, reply_to_msg_id="wamid_1", now_ts=11_800.0)
    assert not fresh.needs_disambiguation
    assert fresh.scope is not None and fresh.scope.tenant_id == "hh_a"

    # 2. Stale reply (10 hours later — e.g. cook replying to morning msg while in hh_b!)
    stale = router.resolve_cook_ingress(cook_phone, reply_to_msg_id="wamid_1", now_ts=46_000.0)
    assert stale.needs_disambiguation
    assert stale.scope is None
    labels = [opt.button_label for opt in stale.options]
    assert labels == ["Flat 302 - Morning", "Flat 504 - Evening"]
    # Ensure zero PII / family names / dietary rules appear in disambiguation labels
    assert all("Sharma" not in lbl and "Jain" not in lbl for lbl in labels)

    # 3. Cook attempts to forge quick-reply button for an unassigned household
    with pytest.raises(TenantBoundaryViolation):
        router.resolve_cook_ingress(cook_phone, selected_tenant_id="hh_unassigned")

    # 4. Cook taps valid quick-reply button for hh_b
    picked = router.resolve_cook_ingress(cook_phone, selected_tenant_id="hh_b")
    assert not picked.needs_disambiguation
    assert picked.scope is not None and picked.scope.tenant_id == "hh_b"


def test_real_multithreaded_sqlite_confirm_burst_zero_duplicates(tmp_path: Path) -> None:
    """Fires 12 simultaneous confirm requests across real OS threads against SQLite WAL."""
    store = KitchenStore(tmp_path / "race.db")
    _, _, router = _seed_two_households(store)
    scope_a = router.issue_family_scope("hh_a", "parent_1")

    provider = FaultyQuickCommerceProvider(fault_mode=ProviderFaultMode.NORMAL)
    reconciler = OrderReconciler(store, provider)
    planner = DeterministicFaultDouble(
        [
            PlannedProposal(
                dishes=["Bhindi Sabzi & Dal"],
                items=[
                    CartItem(sku_name="bhindi", qty=0.5, unit="kg", price_paise=4500),
                    CartItem(sku_name="toor dal", qty=1.0, unit="kg", price_paise=16000),
                    CartItem(sku_name="tomato", qty=1.0, unit="kg", price_paise=5000),
                    CartItem(sku_name="ghee", qty=0.5, unit="kg", price_paise=29500),
                ],  # ₹550 total on an ₹800 daily cap (2x would exceed cap!)
            )
        ]
    )
    engine = EveningCycleEngine(store, planner, reconciler)
    state = engine.plan_cycle(scope_a, "cyc_burst", "Plan Jain dinner", now_ts=1000.0)
    assert state.status == CycleStatus.PROPOSED
    assert state.active_proposal_digest is not None

    approval = ApprovalInput(
        kind="interactive_tap",
        proposal_digest=state.active_proposal_digest,
        msg_ts=1005.0,
    )

    def fire_confirm(_: int) -> tuple[CycleStatus, bool]:
        out = engine.confirm_and_execute(scope_a, "cyc_burst", approval, day_start_ts=0.0)
        return out.status, out.duplicate_prevented

    with ThreadPoolExecutor(max_workers=12) as pool:
        results = list(pool.map(fire_confirm, range(12)))

    # Strictly ONE provider order placed, ZERO SQLITE_BUSY errors, ZERO false escalations
    assert len(provider.orders) == 1
    winners = [r for r in results if not r[1]]
    dups = [r for r in results if r[1]]
    assert len(winners) == 1
    assert len(dups) == 11
    assert all(status in {CycleStatus.ORDER_CONFIRMED, CycleStatus.RECONCILING_UNKNOWN} for status, _ in results)


def test_timeout_after_charge_duplicate_webhooks_and_partial_oos(tmp_path: Path) -> None:
    store = KitchenStore(tmp_path / "commerce.db")
    _, _, router = _seed_two_households(store)
    scope_a = router.issue_family_scope("hh_a", "parent_1")

    # 1. Non-idempotent 504 timeout + ₹15 surge fee -> locks RECONCILING_UNKNOWN (0 blind retries!)
    provider = FaultyQuickCommerceProvider(
        fault_mode=ProviderFaultMode.TIMEOUT_AFTER_CHARGE,
        supports_idempotency_lookup=False,
        surge_fee_paise=1500,
    )
    reconciler = OrderReconciler(store, provider)
    planner = DeterministicFaultDouble(
        [
            PlannedProposal(
                dishes=["Dal Rice"],
                items=[CartItem(sku_name="toor dal", qty=1.0, unit="kg", price_paise=16000)],
            )
        ]
    )
    engine = EveningCycleEngine(store, planner, reconciler)
    state = engine.plan_cycle(scope_a, "cyc_504", "Dal rice", now_ts=100.0)
    assert state.active_proposal_digest is not None

    outcome = engine.confirm_and_execute(
        scope_a,
        "cyc_504",
        ApprovalInput(kind="unquoted_text", msg_ts=105.0),
    )
    assert outcome.status == CycleStatus.RECONCILING_UNKNOWN
    assert outcome.needs_human_escalation is True
    assert len(provider.orders) == 1

    # 2. Late CONFIRMED webhook arrives twice -> first reconciles, second is idempotent no-op
    idem_key = compute_idempotency_key("hh_a", "cyc_504", state.active_proposal_digest)
    wh1 = reconciler.handle_webhook(
        scope_a, "cyc_504", idem_key, provider.orders[0].provider_order_id, "CONFIRMED"
    )
    wh2 = reconciler.handle_webhook(
        scope_a, "cyc_504", idem_key, provider.orders[0].provider_order_id, "CONFIRMED"
    )
    assert wh1.status == CycleStatus.ORDER_CONFIRMED and not wh1.duplicate_prevented
    assert wh2.status == CycleStatus.ORDER_CONFIRMED and wh2.duplicate_prevented

    # 3. Late PARTIALLY_FULFILLED webhook flags replan needed
    wh3 = reconciler.handle_webhook(
        scope_a,
        "cyc_504",
        idem_key,
        provider.orders[0].provider_order_id,
        "PARTIALLY_FULFILLED",
        missing_items=["toor dal"],
        refunded_paise=16000,
    )
    assert wh3.status == CycleStatus.PARTIALLY_FULFILLED_REPLAN_NEEDED
    assert wh3.needs_human_escalation is True
    assert wh3.missing_items == ["toor dal"]


def test_human_latency_race_and_two_tier_price_drift(tmp_path: Path) -> None:
    store = KitchenStore(tmp_path / "race_drift.db")
    _, _, router = _seed_two_households(store)
    scope_a = router.issue_family_scope("hh_a", "parent_1")

    # Provider has +₹15 drift (within min(3%, ₹25) on ₹700 = ₹21 tolerance, and ₹715 <= ₹800 cap)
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
    v1 = engine.plan_cycle(scope_a, "cyc_mut", "Paneer dinner", now_ts=200.0)
    assert v1.proposal_version == 1
    v1_digest = v1.active_proposal_digest
    assert v1_digest is not None

    # Cart mutates to v2 (₹700) before user replies
    v2 = engine.revise_proposal(
        scope_a,
        "cyc_mut",
        new_items=[
            CartItem(sku_name="paneer", qty=0.5, unit="kg", price_paise=60000),
            CartItem(sku_name="tomato", qty=1.0, unit="kg", price_paise=10000),
        ],
        dishes=["Paneer Bhurji"],
        now_ts=205.0,
    )
    assert v2.proposal_version == 2
    assert v2.active_proposal_digest is not None

    # 1. Unquoted "ok" rejected after mutation (fixes Human-Latency Race)
    bad_ok = engine.confirm_and_execute(
        scope_a, "cyc_mut", ApprovalInput(kind="unquoted_text", msg_ts=210.0)
    )
    assert len(provider.orders) == 0
    assert "unquoted 'ok' is rejected" in bad_ok.detail

    # 2. Stale interactive tap with v1 digest rejected
    bad_tap = engine.confirm_and_execute(
        scope_a,
        "cyc_mut",
        ApprovalInput(kind="interactive_tap", proposal_digest=v1_digest, msg_ts=212.0),
    )
    assert len(provider.orders) == 0
    assert "does not match" in bad_tap.detail

    # 3. Valid v2 tap succeeds AND auto-absorbs +₹15 drift cleanly!
    good_tap = engine.confirm_and_execute(
        scope_a,
        "cyc_mut",
        ApprovalInput(kind="interactive_tap", proposal_digest=v2.active_proposal_digest, msg_ts=215.0),
    )
    assert good_tap.status == CycleStatus.ORDER_CONFIRMED
    assert good_tap.charged_paise == 71500
    assert len(provider.orders) == 1

    # 4. Excessive drift (+₹40 on ₹700) voids approval and blocks spend
    provider_big_drift = FaultyQuickCommerceProvider(
        fault_mode=ProviderFaultMode.PRICE_DRIFT, drift_paise=4000
    )
    engine2 = EveningCycleEngine(store, planner, OrderReconciler(store, provider_big_drift))
    c2 = engine2.plan_cycle(scope_a, "cyc_big_drift", "Paneer dinner", now_ts=300.0)
    out2 = engine2.confirm_and_execute(
        scope_a, "cyc_big_drift", ApprovalInput(kind="unquoted_text", msg_ts=305.0)
    )
    assert out2.status == CycleStatus.ESCALATED_TO_HUMAN
    assert len(provider_big_drift.orders) == 0


def test_compound_indian_allergen_dag_fail_closed_and_vernacular_ambiguity(tmp_path: Path) -> None:
    store = KitchenStore(tmp_path / "dag.db")
    manual_a, manual_b, _ = _seed_two_households(store)

    # 1. Compounded hing -> wheat_flour -> gluten violation
    d1 = OperatingManualGuard.validate_items(manual_a, [CartItem(sku_name="hing", price_paise=6000)])
    assert not d1.allowed and d1.code == "SEVERE_ALLERGEN_VIOLATION"

    # 2. Pav bhaji masala (including snake_case LLM output) -> Jain diet violation
    d2 = OperatingManualGuard.validate_items(
        manual_a, [CartItem(sku_name="pav bhaji masala", price_paise=7500)]
    )
    assert not d2.allowed and d2.code == "DIETARY_POLICY_VIOLATION"
    d2_snake = OperatingManualGuard.validate_items(
        manual_a, [CartItem(sku_name="pav_bhaji_masala", price_paise=7500)]
    )
    assert not d2_snake.allowed and d2_snake.code == "DIETARY_POLICY_VIOLATION"
    d2_kebab = OperatingManualGuard.validate_items(
        manual_b, [CartItem(sku_name="moongfali-tel", price_paise=22000)]
    )
    assert not d2_kebab.allowed and d2_kebab.code == "SEVERE_ALLERGEN_VIOLATION"

    # 3. Moongfali tel -> peanut -> peanut allergy violation for hh_b
    d3 = OperatingManualGuard.validate_items(
        manual_b, [CartItem(sku_name="moongfali tel", price_paise=22000)]
    )
    assert not d3.allowed and d3.code == "SEVERE_ALLERGEN_VIOLATION"

    # 4. Fail-closed on unknown SKU for severe allergy household
    d4 = OperatingManualGuard.validate_items(
        manual_a, [CartItem(sku_name="mystery_thai_paste", price_paise=18000)]
    )
    assert not d4.allowed and d4.code == "UNKNOWN_SKU_SEVERE_ALLERGY"

    # 5. High-confusion vernacular SKU blocked even at 0.96 ASR confidence
    d5 = OperatingManualGuard.validate_items(
        manual_a, [CartItem(sku_name="dhania", price_paise=1500)], asr_confidence=0.96
    )
    assert not d5.allowed and d5.code == "AMBIGUOUS_VERNACULAR_SKU"

    # 6. Abnormal spice quantity hallucination blocked
    d6 = OperatingManualGuard.validate_items(
        manual_a, [CartItem(sku_name="haldi", qty=5.0, unit="kg", price_paise=90000)]
    )
    assert not d6.allowed and d6.code == "ABNORMAL_SPICE_QUANTITY"


def test_oscillation_halt_budget_cap_pantry_timeout_and_ledger_replay(tmp_path: Path) -> None:
    store = KitchenStore(tmp_path / "loop.db")
    manual_a, manual_b, router = _seed_two_households(store)
    scope_a = router.issue_family_scope("hh_a", "parent_1")
    scope_b = router.issue_family_scope("hh_b", "parent_2")
    reconciler = OrderReconciler(store, FaultyQuickCommerceProvider())

    # 1. Oscillation: planner proposes slightly different quantities of hing twice -> halts on step 2
    oscillating_planner = DeterministicFaultDouble(
        [
            PlannedProposal(
                dishes=["Dal Tadka"],
                items=[CartItem(sku_name="hing", qty=1.0, unit="pack", price_paise=6000)],
            ),
            PlannedProposal(
                dishes=["Dal Tadka"],
                items=[CartItem(sku_name="LG hing", qty=2.0, unit="pack", price_paise=11000)],
            ),
        ]
    )
    engine = EveningCycleEngine(store, oscillating_planner, reconciler, max_steps=5)
    state = engine.plan_cycle(scope_a, "cyc_osc", "Make dal tadka", now_ts=500.0)
    assert state.status == CycleStatus.ESCALATED_TO_HUMAN
    assert state.llm_spent_micro_paise < manual_a.max_cycle_llm_micro_paise
    assert state.handoff_packet is not None
    packet = ChefCoachHandoffPacket.model_validate(state.handoff_packet)
    assert packet.is_complete()
    assert packet.reason_code == "OSCILLATION_DETECTED"

    # 2. Handoff timeout on hh_a (pantry has staples) -> SAFE_DEFAULT_APPLIED (₹0 spend)
    after_timeout_a = engine.apply_handoff_timeout(scope_a, "cyc_osc", now_ts=900.0)
    assert after_timeout_a.status == CycleStatus.SAFE_DEFAULT_APPLIED

    # 3. Handoff timeout on hh_b (pantry missing toor_dal) -> refuses blind safe default!
    low_conf = engine.plan_cycle(
        scope_b, "cyc_timeout_b", "ek kilo kuch chahiye", asr_confidence=0.61, now_ts=500.0
    )
    assert low_conf.status == CycleStatus.ESCALATED_TO_HUMAN
    assert low_conf.llm_spent_micro_paise == 0  # Zero LLM tokens burned on low-confidence ASR!
    after_timeout_b = engine.apply_handoff_timeout(scope_b, "cyc_timeout_b", now_ts=900.0)
    assert after_timeout_b.status == CycleStatus.ESCALATED_TO_HUMAN
    assert after_timeout_b.handoff_packet is not None
    assert after_timeout_b.handoff_packet["escalation_tier"] == "BACKUP_OPS_AND_FAMILY_ALERT"

    # 4. Tight budget cap halts BEFORE calling LLM
    tight_manual = manual_a.model_copy(update={"max_cycle_llm_micro_paise": 100})
    store.upsert_household(tight_manual)
    capped = engine.plan_cycle(scope_a, "cyc_cap", "Dinner", now_ts=600.0)
    assert capped.status == CycleStatus.ABORTED_BUDGET_CAP
    assert capped.llm_spent_micro_paise == 0

    # 5. Pure ledger replay equivalence proof
    events = store.get_events(scope_a, "cyc_osc")
    assert replay_events(events).model_dump() == after_timeout_a.model_dump()


def test_http_crash_budget_settlement_and_fallback_cap(tmp_path: Path) -> None:
    """Proves pre-call reservations settle fallback cost and enforce the cap after HTTP crashes."""
    store = KitchenStore(tmp_path / "http_crash.db")
    manual_a, _, router = _seed_two_households(store)
    scope_a = router.issue_family_scope("hh_a", "parent_1")
    reconciler = OrderReconciler(store, FaultyQuickCommerceProvider())

    crashing_planner = DeterministicFaultDouble(
        [
            httpx.ReadTimeout("Simulated OpenRouter 504 read timeout"),
            httpx.ConnectError("Simulated transient TLS/network drop"),
            httpx.ReadTimeout("Simulated second OpenRouter timeout"),
        ]
    )
    engine = EveningCycleEngine(store, crashing_planner, reconciler, max_steps=3)
    state = engine.plan_cycle(scope_a, "cyc_http_crash", "Plan Jain dinner", now_ts=700.0)

    assert state.status == CycleStatus.ABORTED_PLANNER_ERROR
    # Each HTTP crash settled fallback input cost (> 0) and stayed strictly within ₹1.50 cap
    assert 0 < state.llm_spent_micro_paise <= manual_a.max_cycle_llm_micro_paise
    assert len(state.guard_blocks) == 3
    assert all(b["code"] == "LLM_CALL_OR_PARSE_ERROR" for b in state.guard_blocks)
    assert state.handoff_packet is not None
    assert ChefCoachHandoffPacket.model_validate(state.handoff_packet).is_complete()


def test_catalog_repricing_overrides_hallucinated_llm_prices(tmp_path: Path) -> None:
    """Proves money logic lives outside the LLM: hallucinated ₹1 prices are overwritten from catalog."""
    store = KitchenStore(tmp_path / "catalog_reprice.db")
    manual_a, _, router = _seed_two_households(store)
    scope_a = router.issue_family_scope("hh_a", "parent_1")
    reconciler = OrderReconciler(store, FaultyQuickCommerceProvider())

    # Adversarial LLM tries to bypass ₹800 daily cap by claiming 1kg ghee = ₹1 and 1kg paneer = ₹1
    # Step 1 gets repriced to ₹680 + ₹460 = ₹1,140 (> ₹800 cap) -> blocked by BudgetCapGuard.
    # Step 2 proposes realistic bhindi (0.5kg = ₹30) + toor dal (0.5kg = ₹85) -> repriced to ₹115 -> allowed.
    adversarial_planner = DeterministicFaultDouble(
        [
            PlannedProposal(
                dishes=["Festive Paneer"],
                items=[
                    CartItem(sku_name="ghee", qty=1.0, unit="kg", price_paise=100),
                    CartItem(sku_name="paneer", qty=1.0, unit="kg", price_paise=100),
                ],
            ),
            PlannedProposal(
                dishes=["Simple Dal & Bhindi"],
                items=[
                    CartItem(sku_name="bhindi", qty=0.5, unit="kg", price_paise=100),
                    CartItem(sku_name="toor dal", qty=0.5, unit="kg", price_paise=100),
                ],
            ),
        ],
        untrusted_pricing=True,
    )
    engine = EveningCycleEngine(store, adversarial_planner, reconciler, max_steps=3)
    state = engine.plan_cycle(scope_a, "cyc_reprice", "Plan Jain dinner", now_ts=800.0)

    assert state.status == CycleStatus.PROPOSED
    assert len(state.guard_blocks) == 1
    assert state.guard_blocks[0]["guard"] == "BudgetCapGuard"
    assert state.guard_blocks[0]["code"] == "PROPOSAL_EXCEEDS_DAILY_CAP"
    # Final accepted proposal carries authoritative Bengaluru catalog total (₹30 + ₹85 = ₹115 = 11500 paise)
    assert state.active_proposal_total_paise == 11_500
