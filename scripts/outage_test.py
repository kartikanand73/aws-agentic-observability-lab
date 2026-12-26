"""How long does it take to notice that the dispatcher stopped?

uv run python -m scripts.outage_test

Pauses the dispatcher schedule, waits for the alarm, and restores the schedule even on failure.
"""

import sys
import time

from scripts._common import connect, outputs, parser
from scripts.failure_experiments import set_schedule
from scripts.integration_test import check, poll, results

ALLOWED_MINUTES = 22  # three five-minute periods, plus alignment and metric delay


def main() -> None:
    args = parser("Dispatcher outage test").parse_args()
    session, _ = connect(args)
    out = outputs(session, args.env)
    cloudwatch = session.client("cloudwatch")
    name = f"ai-obs-{args.env}-dispatcher-not-running"

    def state() -> str:
        return str(cloudwatch.describe_alarms(AlarmNames=[name])["MetricAlarms"][0]["StateValue"])

    if state() != "OK":
        sys.exit("The alarm is not OK, so this test can't measure anything")
    begun = time.monotonic()
    set_schedule(session, out["ScheduleName"], "DISABLED")
    try:
        fired = poll(lambda: state() == "ALARM", 40 * 60, 10)
        minutes = (time.monotonic() - begun) / 60
    finally:
        set_schedule(session, out["ScheduleName"], "ENABLED")
    check(
        "the alarm fired in time", bool(fired) and minutes <= ALLOWED_MINUTES, f"{minutes:.1f} min"
    )
    check("the alarm cleared after the restart", bool(poll(lambda: state() == "OK", 20 * 60, 10)))
    sys.exit(0 if all(results) else 1)


if __name__ == "__main__":
    main()
