"""Started by AgentCore Runtime: turn on OpenTelemetry, then serve requests."""

import os

# Redact prompts, tool data and answers in every trace. Set before anything can read them.
os.environ["OTEL_SEMCONV_STABILITY_OPT_IN"] = "gen_ai_unredacted_attributes="
os.environ["OTEL_INSTRUMENTATION_GENAI_CAPTURE_MESSAGE_CONTENT"] = "false"

if __name__ == "__main__":
    from main import app

    app.run()
