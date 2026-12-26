"""Estimates what the model cost for one agent run.

This is tokens times list price. It is not the total cost: AgentCore Runtime, Lambda, logs and
other services are billed separately. Prices live in model_prices.json, and
`python -m scripts.cost_report --check-prices` compares them with the AWS Price List API.
"""

import json
from decimal import Decimal
from functools import lru_cache
from pathlib import Path

from pydantic import BaseModel


class ModelCost(BaseModel):
    estimated_model_cost_usd: Decimal
    model_id: str
    inference_profile: str
    source_region: str
    pricing_source: str
    price_effective_date: str
    input_usd_per_million: Decimal
    output_usd_per_million: Decimal


@lru_cache(maxsize=1)
def prices() -> dict[str, dict[str, str]]:
    path = Path(__file__).with_name("model_prices.json")
    loaded: dict[str, dict[str, str]] = json.loads(path.read_text(encoding="utf-8"))
    return loaded


def estimate(model_id: str, input_tokens: int, output_tokens: int) -> ModelCost | None:
    """None for a model without a verified price: no figure is better than a wrong one."""
    price = prices().get(model_id)
    if price is None:
        return None
    input_price = Decimal(price["input_usd_per_million"])
    output_price = Decimal(price["output_usd_per_million"])
    total = (input_tokens * input_price + output_tokens * output_price) / 1_000_000
    return ModelCost(
        estimated_model_cost_usd=total,
        model_id=model_id,
        inference_profile=price["inference_profile"],
        source_region=price["source_region"],
        pricing_source=price["pricing_source"],
        price_effective_date=price["effective_date"],
        input_usd_per_million=input_price,
        output_usd_per_million=output_price,
    )
