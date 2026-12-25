# 0011: Multi-machine becomes a bonus milestone

- **Decision (2026-12-25):** M7 (one agent per VM, cloud VMs, clock-sync safeguard) moves out of v1 to a bonus milestone after M9. The order is now M6, M8 (logs), M9 (alerting), then M7 if there's time. It keeps its number, so earlier references to M7 stay right.
- **Why:**
  - The priority is a working proof of concept of the whole path: collect, find the cause, show the evidence, tell someone. Logs and alerting complete that path on one machine; multi-machine widens it.
  - It needs a cloud account and costs money.
  - Nothing in M8 or M9 depends on it.
- **What this leaves unproven:**
  - Taproot has only been run with one agent on one machine.
  - The engine compares timestamps as if they came from one clock. The "too close to call" rule for clocks that disagree (design section 5) isn't built.
  - Connections between machines aren't matched up (decision 0009): only connections between containers on one machine become graph arrows.
  - The agent reaches the demo through a fixed Docker network link (decision 0005).
- **What stays ready for it:** every metric point already carries its host, agents already send to a queue the backend reads, and `internal/cgroup` already knows the systemd layout cloud VMs use.
- **Replaces:** design.md section 4 (Scope), section 5 (Deployment) and section 8 (Milestones), edited to match.
