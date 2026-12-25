"""Run the agent on this computer against a local claim file, with the real Bedrock model.

uv run python -m scripts.run_agent data/claims/01-professional-office-visit.json

Creates nothing in AWS. Each run makes a few small model calls, which cost a fraction of a cent.
"""

import sys
import time
import uuid
from decimal import Decimal
from pathlib import Path

from scripts._common import ROOT, connect, parser

sys.path[:0] = [str(ROOT / "agent"), str(ROOT / "src")]
from claims_agent.agent import (  # noqa: E402
    DEFAULT_MODEL_ID,
    AgentRunError,
    analyze_claim_file,
)
from strands.models import BedrockModel  # noqa: E402


def main() -> None:
    cli = parser("Run the claims agent locally")
    cli.add_argument("files", nargs="+", type=Path)
    cli.add_argument("--model-id", default=DEFAULT_MODEL_ID)
    cli.add_argument("--review-limit", type=Decimal, default=Decimal("5000.00"))
    args = cli.parse_args()
    session, _ = connect(args)
    model = BedrockModel(
        boto_session=session, model_id=args.model_id, temperature=0.0, max_tokens=1000
    )
    failed = False
    for path in args.files:
        correlation_id = str(uuid.uuid4())
        print(f"\n{path.name}  correlation_id={correlation_id}")

        def show(event: str, **fields: object) -> None:
            print(f"  {event}: {fields.get('tool') or fields}")

        started = time.perf_counter()
        try:
            result = analyze_claim_file(
                path.read_bytes,
                model,
                args.review_limit,
                model_id=args.model_id,
                correlation_id=correlation_id,
                emit=show,
            )
        except AgentRunError as error:
            print(f"  FAILED: {error}")
            failed = True
            continue
        print(f"  finished in {time.perf_counter() - started:.1f} s")
        print(result.model_dump_json(indent=2))
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
