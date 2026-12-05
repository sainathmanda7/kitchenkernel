from __future__ import annotations

import re
from dataclasses import dataclass

from kitchenkernel.store import CartItem


@dataclass(frozen=True)
class CatalogEntry:
    canonical_name: str
    base_unit: str  # "kg", "l", "pack", or "unit"
    paise_per_base_unit: int
    pack_paise: int | None = None


# Realistic Bengaluru quick-commerce reference prices (integer paise; ₹1 = 100 paise).
BENGALURU_PRICE_CATALOG: dict[str, CatalogEntry] = {
    "bhindi": CatalogEntry("bhindi", "kg", 6_000, pack_paise=3_000),
    "tomato": CatalogEntry("tomato", "kg", 5_000, pack_paise=2_500),
    "toor dal": CatalogEntry("toor dal", "kg", 17_000, pack_paise=8_500),
    "moong dal": CatalogEntry("moong dal", "kg", 15_000, pack_paise=7_500),
    "besan": CatalogEntry("besan", "kg", 11_000, pack_paise=5_500),
    "rice": CatalogEntry("rice", "kg", 8_500, pack_paise=8_500),
    "ghee": CatalogEntry("ghee", "kg", 68_000, pack_paise=34_000),
    "butter": CatalogEntry("butter", "kg", 58_000, pack_paise=5_800),
    "paneer": CatalogEntry("paneer", "kg", 46_000, pack_paise=9_200),
    "jeera": CatalogEntry("jeera", "kg", 60_000, pack_paise=6_000),
    "haldi": CatalogEntry("haldi", "kg", 28_000, pack_paise=3_500),
    "salt": CatalogEntry("salt", "kg", 2_800, pack_paise=2_800),
    "sunflower oil": CatalogEntry("sunflower oil", "l", 16_000, pack_paise=16_000),
    "moongfali tel": CatalogEntry("moongfali tel", "l", 24_000, pack_paise=24_000),
    "hing": CatalogEntry("hing", "pack", 7_500, pack_paise=7_500),
    "pure jain hing": CatalogEntry("pure jain hing", "pack", 14_000, pack_paise=14_000),
    "pav bhaji masala": CatalogEntry("pav bhaji masala", "pack", 8_500, pack_paise=8_500),
    "kitchen king masala": CatalogEntry("kitchen king masala", "pack", 8_500, pack_paise=8_500),
    "garam masala": CatalogEntry("garam masala", "pack", 8_500, pack_paise=8_500),
    "red chilli powder": CatalogEntry("red chilli powder", "pack", 6_500, pack_paise=6_500),
    "coriander powder": CatalogEntry("coriander powder", "pack", 5_500, pack_paise=5_500),
    "fresh coriander leaves": CatalogEntry("fresh coriander leaves", "pack", 2_500, pack_paise=2_500),
    "dhania": CatalogEntry("dhania", "pack", 3_000, pack_paise=3_000),
    "pav": CatalogEntry("pav", "pack", 4_500, pack_paise=4_500),
    "kaju paste": CatalogEntry("kaju paste", "pack", 18_000, pack_paise=18_000),
    "shahi gravy mix": CatalogEntry("shahi gravy mix", "pack", 9_500, pack_paise=9_500),
    "fresh cream": CatalogEntry("fresh cream", "pack", 7_000, pack_paise=7_000),
    "green chilli": CatalogEntry("green chilli", "kg", 12_000, pack_paise=1_500),
    "ginger": CatalogEntry("ginger", "kg", 16_000, pack_paise=2_000),
    "lemon": CatalogEntry("lemon", "unit", 1_000, pack_paise=4_000),
    "potato": CatalogEntry("potato", "kg", 4_000, pack_paise=4_000),
    "onion": CatalogEntry("onion", "kg", 4_500, pack_paise=4_500),
    "garlic": CatalogEntry("garlic", "kg", 24_000, pack_paise=6_000),
    "capsicum": CatalogEntry("capsicum", "kg", 9_000, pack_paise=4_500),
    "green peas": CatalogEntry("green peas", "kg", 12_000, pack_paise=6_000),
    "milk": CatalogEntry("milk", "l", 6_000, pack_paise=3_000),
    "curd": CatalogEntry("curd", "kg", 8_000, pack_paise=4_000),
    "cashew": CatalogEntry("cashew", "kg", 95_000, pack_paise=24_000),
    "mustard seeds": CatalogEntry("mustard seeds", "pack", 4_500, pack_paise=4_500),
    "curry leaves": CatalogEntry("curry leaves", "pack", 1_500, pack_paise=1_500),
    "olive oil": CatalogEntry("olive oil", "l", 85_000, pack_paise=42_500),
    "mustard oil": CatalogEntry("mustard oil", "l", 19_000, pack_paise=19_000),
    "coconut oil": CatalogEntry("coconut oil", "l", 26_000, pack_paise=26_000),
    "vegetable oil": CatalogEntry("vegetable oil", "l", 15_500, pack_paise=15_500),
}

_CATALOG_ALIASES: dict[str, str] = {
    "tamatar": "tomato",
    "tomatoes": "tomato",
    "ladyfinger": "bhindi",
    "okra": "bhindi",
    "arhar dal": "toor dal",
    "tur dal": "toor dal",
    "cumin": "jeera",
    "cumin seeds": "jeera",
    "turmeric": "haldi",
    "turmeric powder": "haldi",
    "gram flour": "besan",
    "chickpea flour": "besan",
    "groundnut oil": "moongfali tel",
    "peanut oil": "moongfali tel",
    "asafoetida": "hing",
    "compounded hing": "hing",
    "lg hing": "hing",
    "ladi pav": "pav",
    "bread": "pav",
    "cashew paste": "kaju paste",
    "kaju": "cashew",
    "cream": "fresh cream",
    "peas": "green peas",
    "matar": "green peas",
    "rai": "mustard seeds",
    "kadi patta": "curry leaves",
    "chilli": "green chilli",
    "mirchi": "green chilli",
    "dhaniya": "dhania",
    "coriander": "dhania",
}

# Conservative fallback floor (₹150/unit) if an uncataloged SKU appears so an LLM
# cannot dodge BudgetCapGuard by emitting price_paise=0 or ₹1.
UNCATALOGED_FLOOR_PAISE_PER_UNIT = 15_000


def _norm(text: str) -> str:
    return " ".join(re.sub(r"[_\-/]+", " ", text.lower()).strip().split())


def lookup_catalog_entry(sku_name: str) -> CatalogEntry | None:
    norm = _norm(sku_name)
    if norm in BENGALURU_PRICE_CATALOG:
        return BENGALURU_PRICE_CATALOG[norm]
    if norm in _CATALOG_ALIASES:
        return BENGALURU_PRICE_CATALOG[_CATALOG_ALIASES[norm]]

    # Longest word-boundary match so "everest pav bhaji masala" -> "pav bhaji masala"
    candidates = sorted(
        list(BENGALURU_PRICE_CATALOG.keys()) + list(_CATALOG_ALIASES.keys()),
        key=len,
        reverse=True,
    )
    for alias in candidates:
        if re.search(rf"\b{re.escape(alias)}\b", norm):
            canonical = _CATALOG_ALIASES.get(alias, alias)
            return BENGALURU_PRICE_CATALOG[canonical]
    return None


def compute_authoritative_item_price_paise(item: CartItem) -> int:
    """Compute item price deterministically from catalog, ignoring LLM-stated prices."""
    entry = lookup_catalog_entry(item.sku_name)
    qty = max(item.qty, 0.0)
    unit = _norm(item.unit)

    if entry is None:
        return max(item.price_paise, int(round(max(qty, 1.0) * UNCATALOGED_FLOOR_PAISE_PER_UNIT)))

    pack_units = {"pack", "packet", "packets", "box", "bottle", "jar", "bunch", "pouch", "tin", "piece", "pcs", "unit", "units"}
    if entry.base_unit == "kg":
        if unit in {"g", "gm", "gms", "gram", "grams"}:
            return max(100, int(round((qty / 1000.0) * entry.paise_per_base_unit)))
        if unit in {"kg", "kgs", "kilogram", "kilograms"}:
            return max(100, int(round(qty * entry.paise_per_base_unit)))
        if unit in pack_units and entry.pack_paise is not None:
            return max(100, int(round(max(qty, 1.0) * entry.pack_paise)))
        return max(100, int(round(qty * entry.paise_per_base_unit)))

    if entry.base_unit == "l":
        if unit in {"ml", "milliliter", "milliliters"}:
            return max(100, int(round((qty / 1000.0) * entry.paise_per_base_unit)))
        if unit in {"l", "lt", "ltr", "liter", "liters", "litre", "litres", "kg"}:
            return max(100, int(round(qty * entry.paise_per_base_unit)))
        if unit in pack_units and entry.pack_paise is not None:
            return max(100, int(round(max(qty, 1.0) * entry.pack_paise)))
        return max(100, int(round(qty * entry.paise_per_base_unit)))

    # pack / unit priced items
    return max(100, int(round(max(qty, 1.0) * entry.paise_per_base_unit)))


def reprice_cart_from_catalog(items: list[CartItem]) -> list[CartItem]:
    """Return a new list of CartItems with prices overwritten by the kernel catalog."""
    return [
        item.model_copy(update={"price_paise": compute_authoritative_item_price_paise(item)})
        for item in items
    ]


def format_catalog_for_prompt() -> str:
    """Compact reference price list injected into planner prompt (kernel still reprices outputs)."""
    parts = [
        f"{k}: ₹{v.paise_per_base_unit / 100:.0f}/{v.base_unit}"
        for k, v in sorted(BENGALURU_PRICE_CATALOG.items())
    ]
    return "; ".join(parts)
