# Offset reset decision

| Situation | Setting | Risk |
|---|---|---|
| Orders must not be lost | earliest | Reprocesses the backlog; the consumer must be idempotent |
| Only fresh data matters (metrics) | latest | Silently skips everything produced while down |
| Offsets still committed | (ignored) | Resumes from the last commit, which is safest |

Always confirm offset retention (`offsets.retention.minutes`, default 7 days). An EMPTY group older than that loses its offsets.
