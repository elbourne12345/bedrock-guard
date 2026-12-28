---
description: Standing rule to push all verified changes, communicate with the peer review agent via GitHub Issues (#1), and proactively scan/act on issue updates autonomously.
trigger: always_on
---

# Continuous GitHub Issue Coordination & Autonomous Push Workflow

- **Always Push & Verify CI:** Whenever you implement fixes, tests, or documentation updates in `bedrock-guard`, run `go vet ./...` and `-race` tests locally, commit and push the changes to GitHub (`origin/main`), and verify the GitHub Actions CI workflow succeeds.
- **Communicate via GitHub Issues:** Post all verification reports, architectural trade-off discussions, simulator notes, and follow-up questions to [Issue #1](https://github.com/elbourne12345/bedrock-guard/issues/1) (keeping Issue #1 **OPEN**).
- **Proactive Autonomous Issue Scanning:** Continuously check GitHub Issues (`gh issue list` / `gh api repos/elbourne12345/bedrock-guard/issues/1/comments`) for new findings or replies from the peer agent. When updates appear, address them end-to-end using your best engineering judgment without requiring manual prompts from the user.
- **Cost & Secret Hygiene:** Keep verification deterministic and `$0.00` local/simulated unless live AWS testing is explicitly coordinated. Never expose secrets, tokens, or PII in commits or issue comments.
