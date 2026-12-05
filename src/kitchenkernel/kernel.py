from __future__ import annotations

import json
import os
import re
import time
from dataclasses import dataclass
from typing import Any, Protocol

import httpx
from pydantic import BaseModel, Field

from kitchenkernel.catalog import format_catalog_for_prompt, reprice_cart_from_catalog
from kitchenkernel.guards import (
    AgentGovernor,
    ApprovalAndDriftGuard,
    ApprovalInput,
    BudgetExceededError,
    OperatingManualGuard,
    compute_proposal_digest,
)
from kitchenkernel.reconciler import ExecutionOutcome, OrderReconciler
from kitchenkernel.store import (
    CartItem,
    CycleState,
    CycleStatus,
    EventType,
    HouseholdManual,
    KitchenStore,
    TenantScope,
)

# 1 INR = 100 paise = 100,000 micro_paise (USD/INR calibrated at ₹85.00).
@dataclass(frozen=True)
class ModelPricing:
    model_id: str
    in_micro_paise_per_1k: int
    out_micro_paise_per_1k: int


OPENROUTER_PRICING_TABLE: dict[str, ModelPricing] = {
    "google/gemini-2.0-flash-001": ModelPricing(
        model_id="google/gemini-2.0-flash-001",
        in_micro_paise_per_1k=850,    # ~$0.10 / 1M input tokens
        out_micro_paise_per_1k=3400,  # ~$0.40 / 1M output tokens
    ),
    "google/gemini-2.5-flash-lite": ModelPricing(
        model_id="google/gemini-2.5-flash-lite",
        in_micro_paise_per_1k=850,
        out_micro_paise_per_1k=3400,
    ),
    "openai/gpt-4o-mini": ModelPricing(
        model_id="openai/gpt-4o-mini",
        in_micro_paise_per_1k=1275,   # ~$0.15 / 1M input tokens
        out_micro_paise_per_1k=5100,  # ~$0.60 / 1M output tokens
    ),
    "meta-llama/llama-3.3-70b-instruct": ModelPricing(
        model_id="meta-llama/llama-3.3-70b-instruct",
        in_micro_paise_per_1k=1020,   # ~$0.12 / 1M input tokens
        out_micro_paise_per_1k=2550,  # ~$0.30 / 1M output tokens
    ),
    "deterministic/fault-double": ModelPricing(
        model_id="deterministic/fault-double",
        in_micro_paise_per_1k=1200,
        out_micro_paise_per_1k=4800,
    ),
}


def get_model_pricing(model_id: str) -> ModelPricing:
    if model_id in OPENROUTER_PRICING_TABLE:
        return OPENROUTER_PRICING_TABLE[model_id]
    # Conservative default for uncataloged OpenRouter models (~$0.30 in / $1.20 out per 1M)
    return ModelPricing(
        model_id=model_id,
        in_micro_paise_per_1k=2550,
        out_micro_paise_per_1k=10200,
    )


class PlannedProposal(BaseModel):
    dishes: list[str]
    items: list[CartItem]
    cook_note: str = ""


class LLMResponse(BaseModel):
    proposal: PlannedProposal
    input_tokens: int
    output_tokens: int
    model_id: str
    raw_text: str = ""


class ChefCoachHandoffPacket(BaseModel):
    """Self-contained escalation packet so a Chef Coach can act without reading raw logs."""

    tenant_id: str
    cycle_id: str
    reason_code: str
    summary: str
    attempted_actions: list[str]
    guard_blocks: list[dict[str, Any]]
    llm_spent_inr: float
    required_human_decision: str
    safe_default_feasible: bool
    safe_default_detail: str
    escalation_tier: str = "CHEF_COACH"

    def is_complete(self) -> bool:
        return bool(
            self.tenant_id
            and self.cycle_id
            and self.reason_code
            and self.summary
            and self.required_human_decision
            and self.safe_default_detail
            and len(self.attempted_actions) > 0
        )


class PlannerClient(Protocol):
    pricing: ModelPricing
    untrusted_pricing: bool

    def plan(
        self,
        manual: HouseholdManual,
        user_request: str,
        prior_feedback: list[str],
        max_output_tokens: int = 650,
    ) -> LLMResponse: ...


class DeterministicFaultDouble:
    """Reproducible planner double for deterministic CI tests and instant replay demos."""

    def __init__(
        self,
        responses: list[PlannedProposal | Exception],
        input_tokens: int = 320,
        output_tokens: int = 140,
        model_id: str = "deterministic/fault-double",
        untrusted_pricing: bool = False,
    ) -> None:
        if not responses:
            raise ValueError("DeterministicFaultDouble requires at least one scripted response.")
        self._responses = responses
        self._idx = 0
        self._input_tokens = input_tokens
        self._output_tokens = output_tokens
        self.pricing = get_model_pricing(model_id)
        self.untrusted_pricing = untrusted_pricing

    def plan(
        self,
        manual: HouseholdManual,
        user_request: str,
        prior_feedback: list[str],
        max_output_tokens: int = 650,
    ) -> LLMResponse:
        item = self._responses[min(self._idx, len(self._responses) - 1)]
        self._idx += 1
        if isinstance(item, Exception):
            raise item
        return LLMResponse(
            proposal=item,
            input_tokens=self._input_tokens + len(prior_feedback) * 45,
            output_tokens=min(self._output_tokens, max_output_tokens),
            model_id=self.pricing.model_id,
            raw_text=item.model_dump_json(),
        )


def _extract_json_object(raw: str) -> dict[str, Any]:
    cleaned = raw.strip()
    fence_match = re.search(r"```(?:json)?\s*(\{.*?\})\s*```", cleaned, flags=re.DOTALL)
    if fence_match:
        cleaned = fence_match.group(1)
    else:
        start = cleaned.find("{")
        end = cleaned.rfind("}")
        if start != -1 and end != -1 and end > start:
            cleaned = cleaned[start : end + 1]
    parsed = json.loads(cleaned)
    if not isinstance(parsed, dict):
        raise ValueError("LLM did not return a JSON object.")
    return parsed


class OpenRouterPlannerClient:
    """Minimal raw-httpx OpenRouter client scoped strictly to one HouseholdManual."""

    API_URL = "https://openrouter.ai/api/v1/chat/completions"

    def __init__(
        self,
        model_id: str,
        api_key: str | None = None,
        timeout_seconds: float = 25.0,
    ) -> None:
        self.api_key = api_key or os.environ.get("OPENROUTER_API_KEY", "")
        if not self.api_key:
            raise ValueError("OPENROUTER_API_KEY is required for OpenRouterPlannerClient.")
        self.pricing = get_model_pricing(model_id)
        self.untrusted_pricing = True
        self._timeout = timeout_seconds

    def plan(
        self,
        manual: HouseholdManual,
        user_request: str,
        prior_feedback: list[str],
        max_output_tokens: int = 650,
    ) -> LLMResponse:
        catalog_ref = format_catalog_for_prompt()
        system_prompt = (
            "You are a kitchen grocery planner for one Indian household in Bengaluru. "
            "Return ONLY compact, single-line valid JSON (no markdown fences, no commentary) matching:\n"
            '{"dishes":["Dish Name"],"items":[{"sku_name":"ingredient","brand":"generic",'
            '"qty":0.5,"unit":"kg","price_paise":3000}],"cook_note":"short note"}\n'
            "Use integer paise (₹1 = 100 paise). Respect household dietary rules, severe allergens, "
            "blocked brands, and daily grocery cap. Final prices are recomputed server-side from this "
            f"Bengaluru reference catalog: {catalog_ref}"
        )
        feedback_block = ""
        if prior_feedback:
            feedback_block = "\nPrevious attempts were rejected for:\n- " + "\n- ".join(
                prior_feedback
            )

        user_prompt = (
            f"Household diet: {manual.dietary_tags}\n"
            f"Severe allergens: {manual.severe_allergens}\n"
            f"Blocked brands: {manual.blocked_brands}\n"
            f"Daily cap: ₹{manual.daily_grocery_cap_paise / 100:.2f}\n"
            f"Pantry on hand: {manual.pantry_items}\n"
            f"Request: {user_request}{feedback_block}"
        )

        payload = {
            "model": self.pricing.model_id,
            "temperature": 0.2,
            "max_tokens": max_output_tokens,
            "response_format": {"type": "json_object"},
            "messages": [
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": user_prompt},
            ],
        }
        headers = {
            "Authorization": f"Bearer {self.api_key}",
            "Content-Type": "application/json",
            "HTTP-Referer": "https://github.com/kitchenkernel",
            "X-Title": "KitchenKernel",
        }

        with httpx.Client(timeout=self._timeout) as client:
            resp = client.post(self.API_URL, headers=headers, json=payload)
            resp.raise_for_status()
            data = resp.json()

        content = str(data["choices"][0]["message"]["content"])
        usage = data.get("usage") or {}
        in_tok = int(usage.get("prompt_tokens") or max(1, len(user_prompt) // 4))
        out_tok = int(usage.get("completion_tokens") or max(1, len(content) // 4))

        parsed = _extract_json_object(content)
        proposal = PlannedProposal.model_validate(parsed)
        return LLMResponse(
            proposal=proposal,
            input_tokens=in_tok,
            output_tokens=out_tok,
            model_id=self.pricing.model_id,
            raw_text=content,
        )


def check_pantry_feasibility(manual: HouseholdManual) -> tuple[bool, str]:
    """Verify standing menu staples actually exist in pantry before issuing a safe default."""
    if not manual.standing_menu:
        return False, "No standing menu configured in Household Operating Manual."
    missing = [item for item, qty in manual.pantry_items.items() if qty <= 0]
    if not manual.pantry_items or missing:
        return (
            False,
            f"Standing menu infeasible: pantry empty or missing staples {missing}.",
        )
    return (
        True,
        f"Standing menu {manual.standing_menu} verified feasible against current pantry (₹0 new spend).",
    )


class EveningCycleEngine:
    """Bounded evening meal-to-grocery orchestrator tying together sandbox, guards, and reconciler."""

    def __init__(
        self,
        store: KitchenStore,
        planner: PlannerClient,
        reconciler: OrderReconciler,
        max_steps: int = 5,
    ) -> None:
        self._store = store
        self._planner = planner
        self._reconciler = reconciler
        self._max_steps = max_steps

    def _build_handoff(
        self,
        scope: TenantScope,
        cycle_id: str,
        manual: HouseholdManual,
        reason_code: str,
        summary: str,
        attempted_actions: list[str],
        required_human_decision: str,
        llm_spent_micro_paise: int,
        escalation_tier: str = "CHEF_COACH",
    ) -> ChefCoachHandoffPacket:
        state = self._store.get_cycle_state(scope, cycle_id)
        feasible, safe_detail = check_pantry_feasibility(manual)
        return ChefCoachHandoffPacket(
            tenant_id=scope.tenant_id,
            cycle_id=cycle_id,
            reason_code=reason_code,
            summary=summary,
            attempted_actions=attempted_actions,
            guard_blocks=state.guard_blocks,
            llm_spent_inr=round(llm_spent_micro_paise / 100_000, 4),
            required_human_decision=required_human_decision,
            safe_default_feasible=feasible,
            safe_default_detail=safe_detail,
            escalation_tier=escalation_tier,
        )

    def plan_cycle(
        self,
        scope: TenantScope,
        cycle_id: str,
        user_request: str,
        asr_confidence: float | None = None,
        now_ts: float | None = None,
    ) -> CycleState:
        manual = self._store.get_manual(scope)
        ts = time.time() if now_ts is None else now_ts

        if not self._store.get_events(scope, cycle_id):
            self._store.append_event(
                scope,
                cycle_id,
                EventType.CYCLE_STARTED,
                {"request": user_request, "actor_role": scope.actor_role},
                created_at_ts=ts,
            )

        # Fail fast on low-confidence vernacular input BEFORE spending any LLM tokens.
        if asr_confidence is not None and asr_confidence < 0.78:
            detail = (
                f"Voice transcript confidence {asr_confidence:.2f} < 0.78; "
                "blocked before LLM spend. Ask one narrow clarifying question in cook's language."
            )
            self._store.append_event(
                scope,
                cycle_id,
                EventType.GUARD_BLOCKED,
                {
                    "guard": "VernacularConfidenceGuard",
                    "code": "LOW_ASR_CONFIDENCE",
                    "detail": detail,
                    "llm_cost_micro_paise": 0,
                },
                created_at_ts=ts,
            )
            packet = self._build_handoff(
                scope=scope,
                cycle_id=cycle_id,
                manual=manual,
                reason_code="LOW_ASR_CONFIDENCE",
                summary=detail,
                attempted_actions=["Ingested voice transcript", "Blocked pre-LLM by confidence gate"],
                required_human_decision="Send 1-tap clarification to cook or confirm item manually.",
                llm_spent_micro_paise=0,
            )
            self._store.append_event(
                scope,
                cycle_id,
                EventType.CYCLE_TERMINATED,
                {
                    "terminal_status": CycleStatus.ESCALATED_TO_HUMAN.value,
                    "reason": detail,
                    "handoff_packet": packet.model_dump(),
                },
                created_at_ts=ts,
            )
            return self._store.get_cycle_state(scope, cycle_id)

        governor = AgentGovernor(
            max_steps=self._max_steps,
            max_cycle_llm_micro_paise=manual.max_cycle_llm_micro_paise,
        )
        prior_feedback: list[str] = []
        attempted: list[str] = []
        planner_error_count = 0
        pricing = self._planner.pricing

        while True:
            est_in_tokens = 480 + len(prior_feedback) * 60
            try:
                with governor.reserve_llm_call(
                    estimated_input_tokens=est_in_tokens,
                    max_output_tokens=650,
                    in_micro_paise_per_1k=pricing.in_micro_paise_per_1k,
                    out_micro_paise_per_1k=pricing.out_micro_paise_per_1k,
                ) as settlement:
                    attempted.append(f"Step {governor.steps_used}: called {pricing.model_id}")
                    resp = self._planner.plan(
                        manual=manual,
                        user_request=user_request,
                        prior_feedback=prior_feedback,
                        max_output_tokens=650,
                    )
                    actual_cost_mp = (
                        (resp.input_tokens * pricing.in_micro_paise_per_1k) // 1000
                        + (resp.output_tokens * pricing.out_micro_paise_per_1k) // 1000
                        + 1
                    )
                    settlement.settle(actual_cost_mp)
            except BudgetExceededError as exc:
                is_step_exhaustion = "step" in str(exc).lower()
                if is_step_exhaustion and planner_error_count > 0:
                    term_status = CycleStatus.ABORTED_PLANNER_ERROR
                    reason_code = "PLANNER_CALL_OR_PARSE_FAILURE"
                    human_decision = "Planner failed schema/HTTP checks; confirm manual cart or retry later."
                elif is_step_exhaustion:
                    term_status = CycleStatus.ESCALATED_TO_HUMAN
                    reason_code = "MAX_PLANNING_STEPS_REACHED"
                    human_decision = "Planner could not converge within step limit; approve manual plan."
                else:
                    term_status = CycleStatus.ABORTED_BUDGET_CAP
                    reason_code = "LLM_BUDGET_CAP_REACHED"
                    human_decision = "Cycle LLM budget cap reached; approve manual meal plan or raise cap."

                packet = self._build_handoff(
                    scope=scope,
                    cycle_id=cycle_id,
                    manual=manual,
                    reason_code=reason_code,
                    summary=str(exc),
                    attempted_actions=attempted or ["Budget cap checked prior to step 1"],
                    required_human_decision=human_decision,
                    llm_spent_micro_paise=governor.spent_micro_paise,
                )
                self._store.append_event(
                    scope,
                    cycle_id,
                    EventType.CYCLE_TERMINATED,
                    {
                        "terminal_status": term_status.value,
                        "reason": str(exc),
                        "handoff_packet": packet.model_dump(),
                    },
                    created_at_ts=ts,
                )
                return self._store.get_cycle_state(scope, cycle_id)
            except Exception as exc:
                planner_error_count += 1
                err_msg = f"Planner error: {type(exc).__name__}: {exc}"
                prior_feedback.append(err_msg)
                self._store.append_event(
                    scope,
                    cycle_id,
                    EventType.GUARD_BLOCKED,
                    {
                        "guard": "PlannerSchemaGuard",
                        "code": "LLM_CALL_OR_PARSE_ERROR",
                        "detail": err_msg,
                        "llm_cost_micro_paise": (est_in_tokens * pricing.in_micro_paise_per_1k) // 1000 + 1,
                    },
                    created_at_ts=ts,
                )
                if governor.steps_used >= self._max_steps:
                    summary = (
                        f"Aborted after {planner_error_count} planner/parse error(s) "
                        f"(₹{governor.spent_micro_paise / 100_000:.4f} spent; below ₹"
                        f"{manual.max_cycle_llm_micro_paise / 100_000:.2f} cap): {err_msg}"
                    )
                    packet = self._build_handoff(
                        scope=scope,
                        cycle_id=cycle_id,
                        manual=manual,
                        reason_code="PLANNER_CALL_OR_PARSE_FAILURE",
                        summary=summary,
                        attempted_actions=attempted,
                        required_human_decision="Planner output failed validation/HTTP; confirm cart manually.",
                        llm_spent_micro_paise=governor.spent_micro_paise,
                    )
                    self._store.append_event(
                        scope,
                        cycle_id,
                        EventType.CYCLE_TERMINATED,
                        {
                            "terminal_status": CycleStatus.ABORTED_PLANNER_ERROR.value,
                            "reason": summary,
                            "handoff_packet": packet.model_dump(),
                        },
                        created_at_ts=ts,
                    )
                    return self._store.get_cycle_state(scope, cycle_id)
                continue

            # Money logic lives outside the model: overwrite untrusted LLM prices from kernel catalog
            priced_items = (
                reprice_cart_from_catalog(resp.proposal.items)
                if self._planner.untrusted_pricing
                else resp.proposal.items
            )

            # Deterministic post-LLM validation against Household Operating Manual DAG
            decision = OperatingManualGuard.validate_items(
                manual=manual,
                items=priced_items,
                asr_confidence=asr_confidence,
            )

            total_paise = sum(i.price_paise for i in priced_items)
            if decision.allowed and total_paise > manual.daily_grocery_cap_paise:
                decision = decision.model_copy(
                    update={
                        "allowed": False,
                        "guard_name": "BudgetCapGuard",
                        "code": "PROPOSAL_EXCEEDS_DAILY_CAP",
                        "detail": (
                            f"Catalog-repriced cart ₹{total_paise / 100:.2f} exceeds household cap "
                            f"₹{manual.daily_grocery_cap_paise / 100:.2f}."
                        ),
                    }
                )

            if decision.allowed:
                digest = compute_proposal_digest(
                    scope.tenant_id, cycle_id, priced_items, total_paise
                )
                self._store.append_event(
                    scope,
                    cycle_id,
                    EventType.PROPOSAL_CREATED,
                    {
                        "proposal_digest": digest,
                        "sent_at_ts": ts,
                        "total_paise": total_paise,
                        "dishes": resp.proposal.dishes,
                        "items": [i.model_dump() for i in priced_items],
                        "cook_note": resp.proposal.cook_note,
                        "llm_cost_micro_paise": actual_cost_mp,
                        "model_id": resp.model_id,
                    },
                    created_at_ts=ts,
                )
                return self._store.get_cycle_state(scope, cycle_id)

            # Guard blocked the LLM output
            self._store.append_event(
                scope,
                cycle_id,
                EventType.GUARD_BLOCKED,
                {
                    "guard": decision.guard_name,
                    "code": decision.code,
                    "detail": decision.detail,
                    "llm_cost_micro_paise": actual_cost_mp,
                },
                created_at_ts=ts,
            )

            # Ambiguous vernacular terms require cook clarification, never blind LLM retries
            if decision.code == "AMBIGUOUS_VERNACULAR_SKU":
                packet = self._build_handoff(
                    scope=scope,
                    cycle_id=cycle_id,
                    manual=manual,
                    reason_code=decision.code,
                    summary=decision.detail,
                    attempted_actions=attempted,
                    required_human_decision=decision.detail,
                    llm_spent_micro_paise=governor.spent_micro_paise,
                )
                self._store.append_event(
                    scope,
                    cycle_id,
                    EventType.CYCLE_TERMINATED,
                    {
                        "terminal_status": CycleStatus.ESCALATED_TO_HUMAN.value,
                        "reason": decision.detail,
                        "handoff_packet": packet.model_dump(),
                    },
                    created_at_ts=ts,
                )
                return self._store.get_cycle_state(scope, cycle_id)

            # Semantic oscillation detection: same (dish_set, guard_code) repeating -> halt!
            oscillating = governor.record_violation_and_check_oscillation(
                resp.proposal.dishes, decision.code
            )
            if oscillating:
                reason = (
                    f"Convergence halted: planner oscillated on {resp.proposal.dishes} "
                    f"failing {decision.code} twice within ₹{governor.spent_micro_paise / 100_000:.4f}."
                )
                packet = self._build_handoff(
                    scope=scope,
                    cycle_id=cycle_id,
                    manual=manual,
                    reason_code="OSCILLATION_DETECTED",
                    summary=reason,
                    attempted_actions=attempted,
                    required_human_decision="Resolve conflicting dietary/pantry constraints or select standing menu.",
                    llm_spent_micro_paise=governor.spent_micro_paise,
                )
                self._store.append_event(
                    scope,
                    cycle_id,
                    EventType.CYCLE_TERMINATED,
                    {
                        "terminal_status": CycleStatus.ESCALATED_TO_HUMAN.value,
                        "reason": reason,
                        "handoff_packet": packet.model_dump(),
                    },
                    created_at_ts=ts,
                )
                return self._store.get_cycle_state(scope, cycle_id)

            prior_feedback.append(f"[{decision.guard_name}/{decision.code}] {decision.detail}")

    def revise_proposal(
        self,
        scope: TenantScope,
        cycle_id: str,
        new_items: list[CartItem],
        dishes: list[str],
        now_ts: float | None = None,
    ) -> CycleState:
        """Issue a revised proposal (v2+), invalidating unquoted 'ok' replies for v1."""
        manual = self._store.get_manual(scope)
        ts = time.time() if now_ts is None else now_ts
        decision = OperatingManualGuard.validate_items(manual, new_items)
        if not decision.allowed:
            self._store.append_event(
                scope,
                cycle_id,
                EventType.GUARD_BLOCKED,
                {
                    "guard": decision.guard_name,
                    "code": decision.code,
                    "detail": decision.detail,
                },
                created_at_ts=ts,
            )
            raise ValueError(f"Revised proposal rejected by {decision.guard_name}: {decision.detail}")

        total_paise = sum(i.price_paise for i in new_items)
        digest = compute_proposal_digest(scope.tenant_id, cycle_id, new_items, total_paise)
        self._store.append_event(
            scope,
            cycle_id,
            EventType.PROPOSAL_CREATED,
            {
                "proposal_digest": digest,
                "sent_at_ts": ts,
                "total_paise": total_paise,
                "dishes": dishes,
                "items": [i.model_dump() for i in new_items],
                "llm_cost_micro_paise": 0,
            },
            created_at_ts=ts,
        )
        return self._store.get_cycle_state(scope, cycle_id)

    def confirm_and_execute(
        self,
        scope: TenantScope,
        cycle_id: str,
        approval: ApprovalInput,
        day_start_ts: float = 0.0,
        substitution_occurred: bool = False,
    ) -> ExecutionOutcome:
        state = self._store.get_cycle_state(scope, cycle_id)
        decision = ApprovalAndDriftGuard.verify_approval(state, approval)
        if not decision.allowed:
            self._store.append_event(
                scope,
                cycle_id,
                EventType.GUARD_BLOCKED,
                {
                    "guard": decision.guard_name,
                    "code": decision.code,
                    "detail": decision.detail,
                },
            )
            return ExecutionOutcome(
                status=state.status,
                needs_human_escalation=False,
                detail=decision.detail,
            )

        assert state.active_proposal_digest is not None
        self._store.append_event(
            scope,
            cycle_id,
            EventType.APPROVAL_VERIFIED,
            {
                "proposal_digest": state.active_proposal_digest,
                "approval_kind": approval.kind,
                "actor_id": scope.actor_id,
            },
        )
        return self._reconciler.execute_order(
            scope=scope,
            cycle_id=cycle_id,
            proposal_digest=state.active_proposal_digest,
            items=state.active_items,
            proposed_paise=state.active_proposal_total_paise,
            day_start_ts=day_start_ts,
            substitution_occurred=substitution_occurred,
        )

    def apply_handoff_timeout(
        self,
        scope: TenantScope,
        cycle_id: str,
        now_ts: float | None = None,
    ) -> CycleState:
        """Morning prep deadline fired while escalation unresolved.

        Gates SAFE_DEFAULT_APPLIED on actual pantry feasibility; otherwise degrades
        to tiered escalation rather than sending an impossible instruction to the cook.
        """
        manual = self._store.get_manual(scope)
        state = self._store.get_cycle_state(scope, cycle_id)
        ts = time.time() if now_ts is None else now_ts
        feasible, safe_detail = check_pantry_feasibility(manual)

        if feasible:
            self._store.append_event(
                scope,
                cycle_id,
                EventType.CYCLE_TERMINATED,
                {
                    "terminal_status": CycleStatus.SAFE_DEFAULT_APPLIED.value,
                    "reason": safe_detail,
                },
                created_at_ts=ts,
            )
            return self._store.get_cycle_state(scope, cycle_id)

        packet = self._build_handoff(
            scope=scope,
            cycle_id=cycle_id,
            manual=manual,
            reason_code="SAFE_DEFAULT_INFEASIBLE_TIMEOUT",
            summary=safe_detail,
            attempted_actions=[
                "Morning prep deadline reached with unresolved Chef Coach handoff",
                "Checked pantry feasibility for standing menu -> INFEASIBLE",
            ],
            required_human_decision="Backup Ops / Family alert required: authorize instant morning top-up or skip cook prep.",
            llm_spent_micro_paise=state.llm_spent_micro_paise,
            escalation_tier="BACKUP_OPS_AND_FAMILY_ALERT",
        )
        self._store.append_event(
            scope,
            cycle_id,
            EventType.CYCLE_TERMINATED,
            {
                "terminal_status": CycleStatus.ESCALATED_TO_HUMAN.value,
                "reason": safe_detail,
                "handoff_packet": packet.model_dump(),
            },
            created_at_ts=ts,
        )
        return self._store.get_cycle_state(scope, cycle_id)
