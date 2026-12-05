from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Literal

from pydantic import BaseModel

from kitchenkernel.store import CartItem, CycleState, HouseholdManual


class GuardDecision(BaseModel):
    allowed: bool
    guard_name: str
    code: str
    detail: str


class ApprovalInput(BaseModel):
    kind: Literal["interactive_tap", "unquoted_text"]
    proposal_digest: str | None = None
    msg_ts: float


# --- 1. Compound Indian Allergen & Dietary DAG ---
# Maps normalized SKU/ingredient aliases -> canonical sub-ingredients -> dietary/allergen tags.
_CANONICAL_ALIAS_MAP: dict[str, str] = {
    "hing": "compounded_hing",
    "heeng": "compounded_hing",
    "asafoetida": "compounded_hing",
    "compounded hing": "compounded_hing",
    "lg hing": "compounded_hing",
    "pav bhaji masala": "pav_bhaji_masala",
    "sambar masala": "sambar_masala",
    "kitchen king masala": "kitchen_king_masala",
    "moongfali": "peanut",
    "moongfali tel": "peanut_oil",
    "shengdana": "peanut",
    "groundnut": "peanut",
    "groundnut oil": "peanut_oil",
    "peanut": "peanut",
    "peanut oil": "peanut_oil",
    "kaju": "cashew",
    "kaju paste": "cashew",
    "cashew": "cashew",
    "badam": "almond",
    "almond": "almond",
    "atta": "wheat_flour",
    "whole wheat atta": "wheat_flour",
    "maida": "wheat_flour",
    "suji": "semolina",
    "rava": "semolina",
    "dalia": "wheat_flour",
    "wheat": "wheat_flour",
    "pav": "wheat_flour",
    "ladi pav": "wheat_flour",
    "bread": "wheat_flour",
    "paneer": "paneer",
    "milk": "milk",
    "dahi": "curd",
    "curd": "curd",
    "ghee": "ghee",
    "butter": "butter",
    "pyaaz": "onion",
    "onion": "onion",
    "lahsun": "garlic",
    "garlic": "garlic",
    "ginger garlic paste": "ginger_garlic_paste",
    "aloo": "potato",
    "potato": "potato",
    "gajar": "carrot",
    "carrot": "carrot",
    "chicken": "chicken",
    "eggs": "egg",
    "egg": "egg",
    "toor dal": "toor_dal",
    "moong dal": "moong_dal",
    "chana dal": "chana_dal",
    "besan": "gram_flour",
    "rice": "rice",
    "basmati rice": "rice",
    "jeera": "cumin",
    "cumin": "cumin",
    "haldi": "turmeric",
    "turmeric": "turmeric",
    "tomato": "tomato",
    "tamatar": "tomato",
    "bhindi": "okra",
    "okra": "okra",
    "lauki": "bottle_gourd",
    "palak": "spinach",
    "spinach": "spinach",
    "dhania patta": "coriander_leaves",
    "coriander leaves": "coriander_leaves",
    "dhania powder": "coriander_powder",
    "sunflower oil": "sunflower_oil",
    "mustard oil": "mustard_oil",
    "salt": "salt",
    "sendha namak": "salt",
    "pure jain hing": "pure_asafoetida_resin",
}

# Directed graph: conservative 'may contain' composition rules (brand formulas vary;
# e.g. not every pav bhaji masala contains onion/garlic, so the guard fails safe).
_COMPOSITION_DAG: dict[str, tuple[str, ...]] = {
    "compounded_hing": ("pure_asafoetida_resin", "wheat_flour"),
    "pav_bhaji_masala": ("onion_powder", "garlic_powder", "coriander_powder", "chilli"),
    "sambar_masala": ("coriander_powder", "turmeric", "garlic_powder"),
    "kitchen_king_masala": ("onion_powder", "garlic_powder", "cumin"),
    "ginger_garlic_paste": ("ginger", "garlic"),
    "peanut_oil": ("peanut",),
    "semolina": ("wheat_flour",),
}

# Leaf/node -> canonical allergen and dietary tags
_NODE_TAGS: dict[str, frozenset[str]] = {
    "wheat_flour": frozenset({"gluten"}),
    "peanut": frozenset({"peanut"}),
    "cashew": frozenset({"tree_nut"}),
    "almond": frozenset({"tree_nut"}),
    "paneer": frozenset({"dairy"}),
    "milk": frozenset({"dairy"}),
    "curd": frozenset({"dairy"}),
    "ghee": frozenset({"dairy"}),
    "butter": frozenset({"dairy"}),
    "onion": frozenset({"onion", "root_veg", "non_jain"}),
    "onion_powder": frozenset({"onion", "non_jain"}),
    "garlic": frozenset({"garlic", "root_veg", "non_jain"}),
    "garlic_powder": frozenset({"garlic", "non_jain"}),
    "potato": frozenset({"root_veg", "non_jain"}),
    "carrot": frozenset({"root_veg", "non_jain"}),
    "ginger": frozenset({"root_veg", "non_jain"}),
    "chicken": frozenset({"non_veg", "non_jain"}),
    "egg": frozenset({"egg", "non_veg", "non_jain"}),
    # Safe known primitives (explicitly present so fail-closed recognizes them)
    "pure_asafoetida_resin": frozenset(),
    "toor_dal": frozenset(),
    "moong_dal": frozenset(),
    "chana_dal": frozenset(),
    "gram_flour": frozenset(),
    "rice": frozenset(),
    "cumin": frozenset(),
    "turmeric": frozenset(),
    "tomato": frozenset(),
    "okra": frozenset(),
    "bottle_gourd": frozenset(),
    "spinach": frozenset(),
    "coriander_leaves": frozenset(),
    "coriander_powder": frozenset(),
    "sunflower_oil": frozenset(),
    "mustard_oil": frozenset(),
    "salt": frozenset(),
    "chilli": frozenset(),
}

# High-confusion vernacular terms that must never turn directly into a spend
_AMBIGUOUS_VERNACULAR_TERMS: dict[str, str] = {
    "dhania": "Clarify whether cook needs fresh coriander leaves (dhania patta) or coriander powder.",
    "chana": "Clarify whether cook needs chana dal, kala chana, or kabuli chana.",
    "saag": "Clarify which leafy green (palak, sarson, or methi) is needed.",
}

_DIET_FORBIDDEN_TAGS: dict[str, frozenset[str]] = {
    "jain": frozenset({"onion", "garlic", "root_veg", "non_jain", "non_veg", "egg"}),
    "vegetarian": frozenset({"non_veg", "egg"}),
    "eggetarian": frozenset({"non_veg"}),
    "vegan": frozenset({"dairy", "non_veg", "egg"}),
}


_SORTED_ALIASES: tuple[str, ...] = tuple(
    sorted(_CANONICAL_ALIAS_MAP.keys(), key=len, reverse=True)
)


def _normalize_sku(raw_name: str) -> str:
    cleaned = re.sub(r"[_\-/]+", " ", raw_name.lower())
    return " ".join(cleaned.strip().split())


def resolve_ingredient_tags(raw_name: str) -> tuple[bool, frozenset[str], list[str]]:
    """Expand an ingredient through the DAG. Returns (is_known, tags, trace_path)."""
    normalized = _normalize_sku(raw_name)
    canonical = _CANONICAL_ALIAS_MAP.get(normalized)
    if canonical is None:
        # Match longest known alias on word boundaries (e.g. "Everest Pav Bhaji Masala")
        for alias in _SORTED_ALIASES:
            if re.search(rf"(?<!\w){re.escape(alias)}(?!\w)", normalized):
                canonical = _CANONICAL_ALIAS_MAP[alias]
                break
    if canonical is None:
        return False, frozenset(), [normalized]

    visited: set[str] = set()
    stack = [canonical]
    tags: set[str] = set()
    trace: list[str] = []

    while stack:
        node = stack.pop()
        if node in visited:
            continue
        visited.add(node)
        trace.append(node)
        tags.update(_NODE_TAGS.get(node, frozenset()))
        for child in _COMPOSITION_DAG.get(node, ()):
            stack.append(child)

    return True, frozenset(tags), trace


class OperatingManualGuard:
    """Deterministic post-LLM validator enforcing dietary, allergy, brand, and sanity rules."""

    @staticmethod
    def validate_items(
        manual: HouseholdManual,
        items: list[CartItem],
        asr_confidence: float | None = None,
    ) -> GuardDecision:
        if asr_confidence is not None and asr_confidence < 0.78:
            return GuardDecision(
                allowed=False,
                guard_name="VernacularConfidenceGuard",
                code="LOW_ASR_CONFIDENCE",
                detail=f"Voice transcript confidence {asr_confidence:.2f} < 0.78; ask one clarifying question.",
            )

        forbidden_allergens = {a.lower().strip() for a in manual.severe_allergens}
        forbidden_diet_tags: set[str] = set()
        for diet in manual.dietary_tags:
            forbidden_diet_tags.update(_DIET_FORBIDDEN_TAGS.get(diet.lower().strip(), frozenset()))
        blocked_brands = {b.lower().strip() for b in manual.blocked_brands}

        for item in items:
            norm_sku = _normalize_sku(item.sku_name)

            # 1. Ambiguous regional/vernacular term check (independent of ASR confidence)
            if norm_sku in _AMBIGUOUS_VERNACULAR_TERMS:
                return GuardDecision(
                    allowed=False,
                    guard_name="VernacularAmbiguityGuard",
                    code="AMBIGUOUS_VERNACULAR_SKU",
                    detail=_AMBIGUOUS_VERNACULAR_TERMS[norm_sku],
                )

            # 2. Quantity sanity bound (catches hallucinations like "5 kg haldi")
            if item.unit.lower() == "kg" and item.qty >= 3.0 and any(
                s in norm_sku for s in ("haldi", "turmeric", "hing", "masala", "jeera")
            ):
                return GuardDecision(
                    allowed=False,
                    guard_name="PantrySanityGuard",
                    code="ABNORMAL_SPICE_QUANTITY",
                    detail=f"Blocked abnormal quantity: {item.qty} {item.unit} of '{item.sku_name}'.",
                )

            # 3. Blocked brand policy
            if item.brand.lower().strip() in blocked_brands:
                return GuardDecision(
                    allowed=False,
                    guard_name="BrandPolicyGuard",
                    code="BLOCKED_BRAND",
                    detail=f"Brand '{item.brand}' is blocked in household Operating Manual.",
                )

            # 4. Compound Indian Allergen & Dietary DAG check
            known, tags, trace = resolve_ingredient_tags(item.sku_name)

            # Fail-closed rule for high-severity allergy households
            if not known and forbidden_allergens:
                return GuardDecision(
                    allowed=False,
                    guard_name="CompoundAllergenDAG",
                    code="UNKNOWN_SKU_SEVERE_ALLERGY",
                    detail=(
                        f"Fail-closed: '{item.sku_name}' is uncataloged and household has "
                        f"severe allergens {sorted(forbidden_allergens)}."
                    ),
                )

            allergy_hit = tags.intersection(forbidden_allergens)
            if allergy_hit:
                return GuardDecision(
                    allowed=False,
                    guard_name="CompoundAllergenDAG",
                    code="SEVERE_ALLERGEN_VIOLATION",
                    detail=(
                        f"Blocked '{item.sku_name}' -> expansion {trace} contains "
                        f"forbidden allergen(s) {sorted(allergy_hit)}."
                    ),
                )

            diet_hit = tags.intersection(forbidden_diet_tags)
            if diet_hit:
                return GuardDecision(
                    allowed=False,
                    guard_name="CompoundAllergenDAG",
                    code="DIETARY_POLICY_VIOLATION",
                    detail=(
                        f"Blocked '{item.sku_name}' -> expansion {trace} violates "
                        f"household diet {manual.dietary_tags} (tags: {sorted(diet_hit)})."
                    ),
                )

        return GuardDecision(
            allowed=True,
            guard_name="OperatingManualGuard",
            code="PASS",
            detail="All items verified against Operating Manual DAG.",
        )


# --- 2. Digest Binding, Mutated-Cart Approval & Two-Tier Price Drift ---


def compute_proposal_digest(
    tenant_id: str, cycle_id: str, items: list[CartItem], total_paise: int
) -> str:
    canonical = {
        "tenant_id": tenant_id,
        "cycle_id": cycle_id,
        "total_paise": total_paise,
        "items": [
            {
                "sku_name": i.sku_name.lower().strip(),
                "brand": i.brand.lower().strip(),
                "qty": i.qty,
                "unit": i.unit.lower().strip(),
                "price_paise": i.price_paise,
            }
            for i in sorted(items, key=lambda x: (x.sku_name.lower(), x.brand.lower()))
        ],
    }
    blob = json.dumps(canonical, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(blob).hexdigest()[:24]


class ApprovalAndDriftGuard:
    """Enforces cryptographic proposal binding, unquoted-reply race safety, and drift tolerance."""

    @staticmethod
    def verify_approval(state: CycleState, approval: ApprovalInput) -> GuardDecision:
        if state.active_proposal_digest is None or state.active_proposal_sent_at is None:
            return GuardDecision(
                allowed=False,
                guard_name="ApprovalGate",
                code="NO_ACTIVE_PROPOSAL",
                detail="Cannot approve a cycle with no active proposal.",
            )

        if approval.kind == "interactive_tap":
            if approval.proposal_digest != state.active_proposal_digest:
                return GuardDecision(
                    allowed=False,
                    guard_name="ApprovalGate",
                    code="STALE_PROPOSAL_DIGEST",
                    detail=(
                        f"Approval digest '{approval.proposal_digest}' does not match "
                        f"current v{state.proposal_version} digest '{state.active_proposal_digest}'."
                    ),
                )
            return GuardDecision(
                allowed=True,
                guard_name="ApprovalGate",
                code="DIGEST_MATCHED",
                detail=f"Interactive approval matched v{state.proposal_version}.",
            )

        # Unquoted WhatsApp text ("ok" / "👍"): only safe if zero cart mutations occurred.
        if state.proposal_version > 1:
            return GuardDecision(
                allowed=False,
                guard_name="HumanLatencyRaceGuard",
                code="UNQUOTED_APPROVAL_AFTER_MUTATION",
                detail=(
                    f"Cart mutated to v{state.proposal_version} (₹{state.active_proposal_total_paise / 100:.2f}); "
                    "unquoted 'ok' is rejected to prevent human-latency race. Require explicit tap."
                ),
            )

        if approval.msg_ts <= state.active_proposal_sent_at:
            return GuardDecision(
                allowed=False,
                guard_name="HumanLatencyRaceGuard",
                code="APPROVAL_PRECEDES_PROPOSAL",
                detail="Unquoted approval timestamp precedes proposal dispatch.",
            )

        return GuardDecision(
            allowed=True,
            guard_name="ApprovalGate",
            code="UNQUOTED_V1_APPROVED",
            detail="Unquoted approval accepted for unmutated v1 proposal.",
        )

    @staticmethod
    def verify_quote_drift(
        proposed_paise: int,
        live_quote_paise: int,
        daily_cap_paise: int,
        already_spent_paise: int,
        substitution_occurred: bool = False,
    ) -> GuardDecision:
        if substitution_occurred:
            return GuardDecision(
                allowed=False,
                guard_name="DriftAndCapGuard",
                code="SKU_SUBSTITUTION_VOIDED",
                detail="Provider substituted an SKU; prior confirmation is void.",
            )

        if already_spent_paise + live_quote_paise > daily_cap_paise:
            return GuardDecision(
                allowed=False,
                guard_name="BudgetCapGuard",
                code="DAILY_BUDGET_CAP_EXCEEDED",
                detail=(
                    f"Live total ₹{(already_spent_paise + live_quote_paise) / 100:.2f} "
                    f"exceeds household daily cap ₹{daily_cap_paise / 100:.2f}."
                ),
            )

        delta = live_quote_paise - proposed_paise
        if delta <= 0:
            return GuardDecision(
                allowed=True,
                guard_name="DriftAndCapGuard",
                code="QUOTE_WITHIN_PROPOSAL",
                detail="Live quote is at or below approved total.",
            )

        # Two-tier drift policy: auto-absorb tiny upward drift within min(3%, ₹25.00).
        tolerance_paise = min(int(proposed_paise * 0.03), 2500)
        if delta <= tolerance_paise:
            return GuardDecision(
                allowed=True,
                guard_name="DriftAndCapGuard",
                code="DRIFT_AUTO_ABSORBED",
                detail=(
                    f"Upward drift ₹{delta / 100:.2f} absorbed within tolerance "
                    f"₹{tolerance_paise / 100:.2f} and household cap."
                ),
            )

        return GuardDecision(
            allowed=False,
            guard_name="DriftAndCapGuard",
            code="PRICE_DRIFT_EXCEEDS_TOLERANCE",
            detail=(
                f"Upward drift ₹{delta / 100:.2f} exceeds tolerance ₹{tolerance_paise / 100:.2f}; "
                "prior confirmation voided."
            ),
        )


# --- 3. Bounded Agent Governor (Budget Reservation + Oscillation Detection) ---


class BudgetExceededError(RuntimeError):
    """Raised before an LLM call leaves the process if remaining cycle budget is insufficient."""


@dataclass
class LLMCallSettlement:
    reserved_micro_paise: int
    actual_micro_paise: int | None = None

    def settle(self, actual_micro_paise: int) -> None:
        self.actual_micro_paise = max(0, actual_micro_paise)


class AgentGovernor:
    """Bounds steps, ₹ micro-paise spend (pre-call reservation), and constraint oscillation."""

    def __init__(
        self,
        max_steps: int = 5,
        max_cycle_llm_micro_paise: int = 150_000,  # ₹1.50
    ) -> None:
        self.max_steps = max_steps
        self.max_cycle_llm_micro_paise = max_cycle_llm_micro_paise
        self.steps_used = 0
        self.spent_micro_paise = 0
        self.reserved_micro_paise = 0
        self._violation_counts: dict[tuple[tuple[str, ...], str], int] = {}

    @property
    def remaining_micro_paise(self) -> int:
        return max(
            0,
            self.max_cycle_llm_micro_paise - self.spent_micro_paise - self.reserved_micro_paise,
        )

    @contextmanager
    def reserve_llm_call(
        self,
        estimated_input_tokens: int,
        max_output_tokens: int,
        in_micro_paise_per_1k: int,
        out_micro_paise_per_1k: int,
    ) -> Iterator[LLMCallSettlement]:
        """Pre-reserve worst-case call cost and guarantee settlement even on HTTP errors."""
        if self.steps_used >= self.max_steps:
            raise BudgetExceededError(f"Max step limit ({self.max_steps}) reached.")

        worst_case = (
            (estimated_input_tokens * in_micro_paise_per_1k) // 1000
            + (max_output_tokens * out_micro_paise_per_1k) // 1000
            + 1
        )
        if worst_case > self.remaining_micro_paise:
            raise BudgetExceededError(
                f"Projected call cost ₹{worst_case / 100_000:.4f} exceeds remaining budget "
                f"₹{self.remaining_micro_paise / 100_000:.4f}."
            )

        self.reserved_micro_paise += worst_case
        self.steps_used += 1
        settlement = LLMCallSettlement(reserved_micro_paise=worst_case)
        try:
            yield settlement
        finally:
            self.reserved_micro_paise -= worst_case
            # If the call crashed/timed out before settling, charge input-side estimate conservatively.
            if settlement.actual_micro_paise is None:
                fallback = (estimated_input_tokens * in_micro_paise_per_1k) // 1000 + 1
                self.spent_micro_paise += fallback
            else:
                self.spent_micro_paise += settlement.actual_micro_paise

    def record_violation_and_check_oscillation(
        self, dishes: list[str], guard_code: str
    ) -> bool:
        """Detect semantic oscillation by canonical (dish_set, guard_code) signature."""
        sig = (tuple(sorted(d.lower().strip() for d in dishes)), guard_code)
        count = self._violation_counts.get(sig, 0) + 1
        self._violation_counts[sig] = count
        return count >= 2
