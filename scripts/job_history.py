"""Print the audit history of one job.

uv run python -m scripts.job_history <correlation id>
"""

import sys
from typing import Any

from boto3.dynamodb.conditions import Key

from scripts._common import connect, outputs, parser


def main() -> None:
    cli = parser("Show every state change of a job")
    cli.add_argument("correlation_id")
    args = cli.parse_args()
    session, _ = connect(args)
    out = outputs(session, args.env)
    database = session.resource("dynamodb")
    records: list[dict[str, Any]] = database.Table(out["AuditTableName"]).query(
        KeyConditionExpression=Key("job_id").eq(args.correlation_id), ConsistentRead=True
    )["Items"]
    if not records:
        sys.exit("No history: unknown ID, created before the audit table, or past its retention")
    for r in records:
        change = f"{r.get('previous_state', '-')} -> {r['new_state']}"
        print(
            f"{int(r['sequence']):>3}  {r['occurred_at'][:23]}  {change:<26} {r['outcome']:<16}"
            f" {r['component']:<24} attempt {r['attempt']}  {r.get('reason', '')}"
        )
    job: dict[str, Any] = database.Table(out["TableName"]).get_item(  # type: ignore[assignment]
        Key={"job_id": args.correlation_id}
    )
    expected = int(job.get("Item", {}).get("audit_sequence", 0))
    print("Complete" if expected == len(records) else f"INCOMPLETE: the job counts {expected}")


if __name__ == "__main__":
    main()
