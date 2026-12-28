"""Write the CDK dashboard as a Terraform template, so there is one dashboard to maintain.

uv run python -m scripts.export_dashboard

Run it after changing the dashboard in infra/observability.py. A test fails if you forget.
"""

from scripts._common import ROOT
from scripts._template import dashboard_template

TARGET = ROOT / "terraform" / "modules" / "observability" / "dashboard.json.tftpl"


def main() -> None:
    TARGET.write_text(dashboard_template(), encoding="utf-8", newline="\n")
    print(f"Wrote {TARGET.relative_to(ROOT)}")


if __name__ == "__main__":
    main()
