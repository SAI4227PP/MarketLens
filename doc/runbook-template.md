# Runbook Template (Quant Production)

## 1. Runbook Metadata
- Service/Component:
- Owner Team:
- On-call Rotation:
- Severity Levels Used:
- Last Updated (UTC):
- Related PR/Release:

## 2. Purpose
Describe what this component does, where it sits in the pipeline, and why it is operationally critical.

## 3. Architecture Context
- Upstream dependencies:
- Downstream dependencies:
- Data providers:
- Storage/stream dependencies:
- API consumers:

## 4. Operational SLOs and Guardrails
- Availability target:
- p99 latency target:
- Freshness lag threshold:
- Error-rate threshold:
- Data-quality threshold:

## 5. Key Dashboards and Metrics
List links and metric names used for first-response diagnosis.

- Dashboard:
- Core metrics:
  - throughput
  - p50/p95/p99 latency
  - stale feed count
  - dropped/invalid message rate
  - retry/error burst indicators

## 6. Alerts and Meanings
### Alert: Feed Stale
- Trigger condition:
- Impact:
- Likely causes:
- Immediate checks:
- Remediation:
- Escalation path:

### Alert: Latency SLO Breach
- Trigger condition:
- Impact:
- Likely causes:
- Immediate checks:
- Remediation:
- Escalation path:

### Alert: Error Rate Spike
- Trigger condition:
- Impact:
- Likely causes:
- Immediate checks:
- Remediation:
- Escalation path:

## 7. Incident Response Procedure
1. Acknowledge alert and assign incident owner.
2. Identify blast radius (symbols, venues, services, users).
3. Verify market-data freshness and provider health.
4. Check recent deploys/config changes.
5. Apply mitigation (traffic shift/fallback/circuit break).
6. Confirm recovery via SLO and quality metrics.
7. Record timeline, root cause, and follow-up actions.

## 8. Standard Diagnostic Commands
Populate with environment-specific commands used during incidents.

```text
# health checks
# logs by correlation id / symbol
# stream lag checks
# cache/storage connectivity checks
```

## 9. Failure Scenarios and Playbooks
### Scenario A: Provider Outage
- Detection:
- Fallback mode:
- Data quality implications:
- Recovery criteria:

### Scenario B: Schema Drift
- Detection:
- Quarantine behavior:
- Hotfix path:
- Communication template:

### Scenario C: Degraded Feature Quality
- Detection:
- Risk gate behavior:
- Disable/downgrade procedure:
- Re-enable criteria:

## 10. Risk Controls
- Hard-stop conditions:
- Circuit breaker thresholds:
- Stale-data handling policy:
- Manual override procedure:

## 11. Rollback Procedure
1. Identify last known good artifact/config.
2. Apply rollback in controlled order.
3. Validate service health and core metrics.
4. Notify stakeholders and update incident timeline.

## 12. Communication Templates
### Internal Incident Update
- Current status:
- Impact:
- Mitigation in progress:
- ETA to next update:

### Post-Incident Summary
- Root cause:
- User/business impact:
- Time to detect:
- Time to mitigate:
- Preventive actions:

## 13. Postmortem and Preventive Actions
- Required postmortem for Sev-1/Sev-2:
- Action items with owners and due dates:
- Monitoring/risk-control gaps identified:

