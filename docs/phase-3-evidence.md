# Phase 3 evidence

Measured on 2026-12-25 against the deployed `ai-obs-dev` environment in us-east-1, run `8287292f`.

## How it was released

1. Deployed with the agent present but switched off (`analyzer=deterministic`).
2. Ran the earlier live tests again: Phase 1 passed 8 of 8 (without its slow DLQ check), and Phase 2
   passed 14 of 14.
3. Switched the agent on and ran the Phase 3 test.

Across both steps, 3 resources were added, 6 were updated in place and none were replaced. Locally,
152 tests pass.

## Live test results

`scripts/integration_test_phase3.py --rounds 3`: **13 of 13 checks passed.**

| Check | Result |
|---|---|
| All 21 valid claims (7 files, 3 times each) completed | Pass |
| Rejected claims never reached the agent | Pass |
| The agent analyzed every claim | Pass |
| Every answer used all three tools | Pass |
| Totals are exact and the right claims were flagged | Pass |
| No summary uses the words approved, denied, covered or payable | Pass |
| The agent continued the worker's trace | Pass |
| One trace shows the worker, the agent and its tools | Pass |
| The agent's own logs carry the correlation ID | Pass |
| The agent's logs carry the same trace ID | Pass |
| A duplicate message did not call the agent again | Pass |
| No member or provider details in logs or traces | Pass |
| The model's words are not in logs or traces | Pass |

The last check looked for the start of one claim's summary in the pipeline's logs, the agent's logs
and `aws/spans`.

## Time and cost per claim

| | Phase 2 arithmetic | Phase 3 agent |
|---|---|---|
| Processing time | 36 ms average | 5.4 s average (3.8 to 9.8 s) |
| Model tokens | None | About 6,150 in, 140 out |
| Model cost | None | About $0.0024 |

The cost uses $0.33 and $2.75 per million tokens, confirmed in Phase 4 with the AWS Price List API. It
does not include AgentCore Runtime, which is billed separately and was not measured.

## One claim, one trace

`03-institutional-inpatient.json`, correlation ID `d71cae7f-3ad7-5df6-9c71-16488b1f29ed`, trace
`1-6b2eee0e-c3b38b280ceffd4aeb494bad`:

```text
process_job                                 4,477 ms   worker
  claim_job                                     9 ms
  load_claim                                   91 ms
  analyze_claim                             4,366 ms
    invoke_agent                            4,365 ms   waiting for the agent
      POST /invocations                     2,957 ms   agent
        invoke_agent claims-analysis-agent  2,787 ms
          chat                                521 ms   decides to read the claim
          execute_tool read_claim             143 ms
          chat                                477 ms
          execute_tool analyze_claim            1 ms
          chat                                521 ms
          execute_tool check_policy_rules       1 ms
          chat                              1,112 ms   writes the answer
  save_result                                  10 ms
```

**The model accounts for 2.6 of the 4.5 seconds.** Reaching and starting the agent took about 1.4
seconds. The tools took almost nothing.

The saved answer:

> This institutional claim (CLM-00000003) covers services from 2026-10-12 to 2026-10-15 with a total
> charge of $21,064.37. The largest line, line 2, represents 60.8% of the total charge at $12,800.00.

To investigate: "The total charge of $21,064.37 exceeds the review limit of $5,000.00 and requires
further review".

## Problems found and fixed on the way

1. **A figure the model misread.** Told a claim was at "421.3 percent of the limit", it wrote that the
   claim "exceeds the review limit by a factor of 421.3". The tool now gives the excess in dollars. All
   21 later summaries were read by hand and were accurate.
2. **A rounding bug.** $4,499.99 counted as 90% of $5,000. A boundary test caught it.
3. **A missing trace ID.** Powertools fills `xray_trace_id` only inside Lambda, so the agent logs
   `trace_id` instead.

## Known limitations

1. **A summary can still contain a wrong figure.** Code protects the saved amounts and flags, not the
   wording. Twenty-one claims from seven files is a small sample.
2. **A crash can cost a second agent call**, if it happens after the agent answers and before the
   result is saved. Only one result is ever saved.
3. **Failures take longer to give up.** With the agent on, five attempts take about an hour.
4. **Bursts queue up.** At most five agent calls run at once; in this test one claim waited 22 seconds.
5. **Agent failures were tested locally, not in AWS**: wrong totals, error replies, unreadable replies
   and timeouts.
6. **The model may run outside us-east-1**, in Ohio or Oregon.
7. **Nothing alerts on failures yet**, and there are no custom metrics or dashboards.
8. **The Lambda functions still use the X-Ray SDK**, whose support ends on 2027-02-25. The agent already
   uses OpenTelemetry.
