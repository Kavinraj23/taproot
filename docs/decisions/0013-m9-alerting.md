# 0013: Alerting (M9)

M9's goal (design section 8): "Flip the Kafka flag, get a message naming Kafka with a link to the evidence."

**Status (2026-12-25): done, and proven live; see "Proof".**

## Decision

- **Alerts go by email** over SMTP (`internal/notify`), the user's choice over Slack. By default they go to mailpit, a test inbox on this machine (http://localhost:8025). Real mail needs settings in `deploy/.env`, which git ignores (README, "Alerts by email").
- **Two messages per incident:** one when it opens, one when it's over. The first names the cause and the confidence, and shows what went abnormal against normal, what it affects, the reasons, up to 5 matching log lines and a link to the Incident dashboard at the right time.
- **The first message waits a minute** after the incident is recorded.
- **What was sent is kept in Postgres** (`alerts_sent`, one row per incident and kind). A row is written only once the mail server has accepted the message.
- **Its own loop:** every 10 seconds, apart from the engine's checks.
- **No old news:** the first time alerts are turned on, existing incidents are marked as told. An opened message that couldn't go out within 24 hours is dropped, and then no "recovered" message is sent either.

## Why

- **The wait:** symptoms turn abnormal after their cause. A message sent at once would often say "nothing else is affected".
- **At least once, never zero:** if the engine dies between sending and noting it, the message goes out again. That's the pipeline's own rule. The Message-ID is the same both times, so the repeat can be recognised.
- **A separate loop:** a slow or dead mail server must not hold up finding causes.
- **Escaped content:** component names and log lines come from the watched system, so the HTML is escaped and header values are kept on one line.

## Limits

- A cause that recovers within the wait still gets both messages. #24, a 30-second CPU burst, did.
- Confidence that changes after the first message isn't sent again.
- One list of addresses for everything: no routing, silencing or grouping.
- Nobody is emailed when Taproot itself can't judge (decision 0010, task 9).
- Only the local test inbox has been used. Sending through a real provider (TLS, login) is written but untested.

## Proof

Passed twice live, on incidents #27 and #34. The table is #27's.

`scripts/check-alerts.sh` (`make alert-proof`), incident #27 on 2026-12-25. It stops the mail server, flips the Kafka flag, restarts the engine while the message is waiting, and brings the mail server back:

| Check | Result |
|---|---|
| A1 with the mail server down, the message waits and isn't marked sent | PASS |
| A2 the Kafka drill itself | PASS, incident opened 28 s after the flag |
| A3 exactly one message names kafka | PASS |
| A4 exactly one message says it recovered | PASS |
| A5 it shows the evidence | PASS |
| A6 it links to this incident | PASS |
| A7 the link opens | PASS |
