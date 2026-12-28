# Autonomous Agent Coordination & Reporting Workflow

1. **GitHub Issue Coordination (`#1`)**
   - Coordinate continuously with peer review/testing agents via [Issue #1](https://github.com/elbourne12345/bedrock-guard/issues/1) (and any newly opened repository issues). **Keep Issue #1 open.**
   - Scan GitHub Issues/comments proactively for updates. When new review findings, reproducers, or design answers arrive, act on them autonomously using best engineering judgment without waiting for manual user intervention.
   - Always push verified changes to GitHub (`origin/main`) and confirm GitHub Actions CI passes before posting verification results.

2. **Mandatory Verification Report Contents**
   - Post review findings, design responses, test results, and follow-up verification to [Issue #1](https://github.com/elbourne12345/bedrock-guard/issues/1) as well as summarizing them for the user.
   - Include the revision reviewed, the fix revision & CI run link, what was verified, any simulator/schema changes, what remains open, and exact commands to reproduce.
   - Explicitly distinguish local deterministic / simulated runs (`$0.00`) from live AWS runs (do **not** run paid live AWS calls without explicit coordination).
   - Omit secrets, tokens, personal data, and sensitive payloads. If posting to GitHub fails, report what remains unpublished.
