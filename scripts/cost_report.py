"""Three different cost figures, kept apart.

uv run python -m scripts.cost_report [--hours 24] [--check-prices] [--billed]

1. Estimated model cost: tokens x list price, from our own metric.
2. Measured runtime use: vCPU-hours and GB-hours reported by AgentCore, x list price.
3. Billed AgentCore cost: from Cost Explorer, only with --billed. AWS charges $0.01 per request, and
   figures appear about a day late.
"""

import json
import sys
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any

import boto3

from scripts._common import REGION, ROOT, connect, outputs, parser

sys.path.insert(0, str(ROOT / "src"))
from shared.metric_catalog import NAMESPACE  # noqa: E402
from shared.model_cost import prices  # noqa: E402

# Price List usage types for the models in model_prices.json: input, output.
MODEL_USAGE = {
    "us.amazon.nova-2-lite-v1:0": (
        "USE1-Nova2.0Lite-input-tokens",
        "USE1-Nova2.0Lite-output-tokens",
    )
}


def list_prices(session: boto3.Session, service: str, *filters: tuple[str, str]) -> list[Any]:
    """(usage type, USD, unit, effective date) from the AWS Price List API."""
    found = []
    pages = (
        session.client("pricing")
        .get_paginator("get_products")
        .paginate(
            ServiceCode=service,
            Filters=[{"Type": "TERM_MATCH", "Field": f, "Value": v} for f, v in filters],
        )
    )
    for page in pages:
        for raw in page["PriceList"]:
            product = json.loads(raw)
            usage = product["product"]["attributes"].get("usagetype", "")
            for term in product["terms"].get("OnDemand", {}).values():
                for price in term["priceDimensions"].values():
                    usd = Decimal(price["pricePerUnit"].get("USD", "0"))
                    found.append((usage, usd, price["unit"], term["effectiveDate"][:10]))
    return found


def check_model_prices(session: boto3.Session) -> bool:
    ok = True
    for model, usages in MODEL_USAGE.items():
        ours = prices()[model]
        expected = (ours["input_usd_per_million"], ours["output_usd_per_million"])
        for usage, figure in zip(usages, expected, strict=True):
            [(_, usd, unit, date)] = list_prices(session, "AmazonBedrock", ("usagetype", usage))
            per_million = usd * 1000 if unit == "1K tokens" else usd
            same = per_million == Decimal(figure) and date == ours["effective_date"]
            ok &= same
            print(f"  {usage}: ${per_million.normalize()} per million from {date}: "
                  f"{'matches' if same else f'DIFFERS from ours, ${figure}'}")  # fmt: skip
    return ok


def total(cloudwatch: Any, query: dict[str, Any], start: datetime, end: datetime) -> float:
    pages = cloudwatch.get_paginator("get_metric_data").paginate(
        MetricDataQueries=[
            {"Id": "m", "MetricStat": {"Metric": query, "Period": 3600, "Stat": "Sum"}}
        ],
        StartTime=start,
        EndTime=end,
    )
    return float(sum(v for page in pages for r in page["MetricDataResults"] for v in r["Values"]))


def main() -> None:
    cli = parser("Cost report")
    cli.add_argument("--hours", type=int, default=24)
    cli.add_argument("--check-prices", action="store_true", help="compare with the AWS price list")
    cli.add_argument("--billed", action="store_true", help="also ask Cost Explorer ($0.01)")
    args = cli.parse_args()
    session, _ = connect(args)
    if args.check_prices:
        print("Model prices:")
        if not check_model_prices(session):
            raise SystemExit("Update src/shared/model_prices.json and deploy")
    cloudwatch = session.client("cloudwatch")
    end = datetime.now(UTC)
    start = end - timedelta(hours=args.hours)

    def ours(name: str, service: str) -> float:
        dimensions = {"environment": args.env, "service": f"ai-obs-{args.env}-{service}"}
        query = {
            "Namespace": NAMESPACE,
            "MetricName": name,
            "Dimensions": [{"Name": k, "Value": v} for k, v in dimensions.items()],
        }
        return total(cloudwatch, query, start, end)

    jobs = ours("JobsCompleted", "processor")
    calls = ours("AgentInvocations", "processor")
    cost = ours("EstimatedModelCost", "claim-agent")
    tokens = [ours(n, "claim-agent") for n in ("AgentInputTokens", "AgentOutputTokens")]
    print(f"\nLast {args.hours} hours: {jobs:.0f} completed jobs, {calls:.0f} agent calls")
    print(f"1. Estimated model cost: ${cost:.4f} ({tokens[0]:.0f} input, {tokens[1]:.0f} output)")
    if jobs:
        print(f"   Per completed job, failed attempts included: ${cost / jobs:.5f}")

    arn = outputs(session, args.env)["AgentRuntimeArn"]
    print("2. Measured runtime use (up to 60 minutes late):")
    runtime = list_prices(session, "AmazonBedrockAgentCore", ("regionCode", REGION))
    for name, word in (("CPUUsed-vCPUHours", "vcpu"), ("MemoryUsed-GBHours", "memory")):
        query = {
            "Namespace": "AWS/Bedrock-AgentCore",
            "MetricName": name,
            "Dimensions": [
                {"Name": "Service", "Value": "AgentCore.Runtime"},
                {"Name": "Resource", "Value": arn},
            ],
        }
        used = total(cloudwatch, query, start, end)
        match = [p for p in runtime
                 if "runtime" in p[0].lower() and "consumption" in p[0].lower()
                 and word in p[0].lower()]  # fmt: skip
        # AWS lists several platform variants, and the metric does not say which one applies.
        costs = [float(usd) * used for _, usd, _, _ in match]
        print(f"   {name}: {used:.6f}, about ${min(costs):.5f} to ${max(costs):.5f}")
        for usage, usd, unit, date in sorted(match):
            print(f"      {usage}: ${usd.normalize()} per {unit} from {date}")

    print("3. Billed AgentCore cost:")
    if not args.billed:
        print("   not requested (--billed)")
        return
    explorer = session.client("ce")
    result = explorer.get_cost_and_usage(
        TimePeriod={
            "Start": (end - timedelta(days=max(2, args.hours // 24))).date().isoformat(),
            "End": (end + timedelta(days=1)).date().isoformat(),
        },
        Granularity="DAILY",
        Metrics=["UnblendedCost"],
        GroupBy=[{"Type": "DIMENSION", "Key": "SERVICE"}],
    )
    for day in result["ResultsByTime"]:
        rows = [g for g in day["Groups"] if "bedrock" in g["Keys"][0].lower()]
        state = "estimated" if day["Estimated"] else "final"
        for row in rows:
            amount = float(row["Metrics"]["UnblendedCost"]["Amount"])
            print(f"   {day['TimePeriod']['Start']} {row['Keys'][0]}: ${amount:.4f} ({state})")
        if not rows:
            print(f"   {day['TimePeriod']['Start']}: nothing billed yet ({state})")
    print("   This covers the whole account, not only this lab.")


if __name__ == "__main__":
    main()
