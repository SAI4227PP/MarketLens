# PR Checklist (Quant Engineering Standard)

Use this checklist for every pull request before review/merge.

## 1. Problem and Scope
- [ ] Problem statement is explicit and measurable.
- [ ] Instruments/universe and time horizon are documented.
- [ ] Acceptance criteria are defined.

## 2. Data Contracts
- [ ] Input/output contract changes are documented.
- [ ] Schema version impact is identified.
- [ ] Timestamp semantics (`event_time`, `ingest_time`) are preserved.
- [ ] Source/provenance fields are retained.

## 3. Risk and Control Gates
- [ ] Stale-data handling is defined and implemented.
- [ ] Circuit breakers/guardrails are present where required.
- [ ] Hard-stop or safe-degradation behavior is tested.
- [ ] Thresholds are config-driven (not hard-coded).

## 4. Implementation Quality
- [ ] Logic is modular with clear boundaries (connector/feature/service/api).
- [ ] Error handling is actionable and contextual.
- [ ] No hidden side effects in critical paths.
- [ ] Configuration values are environment-scoped.

## 5. Testing and Validation
- [ ] Unit tests added/updated for core logic.
- [ ] Integration tests added/updated for cross-module flow.
- [ ] Determinism/replay checks completed where applicable.
- [ ] Performance/latency impact assessed for hot paths.
- [ ] Edge/failure cases are covered (gaps, duplicates, malformed input).

## 6. Observability
- [ ] New/updated metrics for critical path.
- [ ] Structured logs include correlation context.
- [ ] Alerts updated for new failure conditions.
- [ ] Runbook impacts documented.

## 7. Release and Rollback
- [ ] Rollout plan defined (staging/canary/production).
- [ ] Rollback trigger and procedure documented.
- [ ] Backward compatibility and migration implications reviewed.

## 8. Documentation
- [ ] Relevant docs updated in `doc/`.
- [ ] README impact reviewed and updated if needed.
- [ ] Config additions/changes documented.

## 9. Reviewer Notes (Author-Filled)
- [ ] Validation evidence attached (logs, metrics, test outputs).
- [ ] Known limitations and residual risks listed.
- [ ] Follow-up items tracked with owners.

## Suggested PR Description Block

```text
## Intent
- Hypothesis/goal:
- Scope:

## Contract Changes
- Input:
- Output:
- Compatibility:

## Risk Controls
- Stale-data policy:
- Circuit breakers:

## Validation
- Unit:
- Integration:
- Replay/Determinism:
- Performance:

## Operations
- Metrics/alerts:
- Runbook updates:

## Release Plan
- Canary scope:
- Rollback trigger:
```

