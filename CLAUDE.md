# Taproot

## Ground rules

- Treat `docs/design.md` as settled. Ask before deviating from it.
- Work on one task at a time, from a plan made in Claude's plan mode (`/plan`). Don't write plan files to `docs/`.
- Write tests from the plan's test cases before implementing.
- Explain what changed after each task.

## Current direction (2026-12-25)

- Priority: a working proof of concept through M9. Order: M6, M8 (logs), M9 (alerting). M7 (multi-machine) is a bonus milestone after M9, not started without the user asking (docs/decisions/0011).
- Until M9 is done, don't stop for plans or understanding checks: record what was built and why in `docs/decisions/`. Comprehension checks for M6, M8 and M9 happen together at the end.

## Hand-written pieces

Do not write these. Give hints instead (approach, pitfalls, pointers to the design doc), and let the user write the code. See the ownership table in `docs/design.md`.

1. Context propagation in the Python Kafka worker (learning target 1: trace propagation). Waived for M4 task 6 at the user's request (2026-11-23): Claude writes it and explains it back, with understanding checks.
2. Dedup keys and commit-after-write in the backend processor (learning target 2: reliable data movement). Waived for M3 and for M4 span dedup at the user's request: Claude wrote them and explains them back (docs/decisions/0007, 0008).
3. Root-cause graph walk, shared dependency + timing order (learning target 3: graph-based root cause). Waived for M6 task 4 at the user's request (2026-12-02): Claude writes it and explains it back, with understanding checks.

You may write the tests for these and the code around them, but not the pieces themselves.

## Interview prep artifact

The "Taproot Field Guide" artifact (slug `69bad324-d26f-47ea-8b92-185111402448`) is the user's onboarding and interview-prep page. Update it at the close of every milestone, before the merge:

- Add a section for the milestone in the style of the existing ones: an everyday analogy, a worked example with real data, feature cards with file paths, how it was proven, limits.
- Update the hero (milestone track, facts), the system diagram, the crash-course cards, glossary, decisions, build stories, run commands, the pitches and flashcards, and "What's next".
- Update the "Code tour": a reading order through the code with `file:line` ranges, checked against the tree at that commit.
- Use only facts from the repo and `docs/decisions/`. Edit with `edit_version`. Never publish part of the page as the whole page.
