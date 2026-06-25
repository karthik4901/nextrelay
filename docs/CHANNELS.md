# Channel naming

| Pattern | Purpose | Publish | Subscribe |
|---------|---------|---------|-----------|
| `match:{id}` | Live score deltas | Server only | Public |
| `match:{id}:scorecard` | Full scorecard refresh hint | Server only | Public |
| `fantasy:league:{id}` | Fantasy leaderboard deltas | Fantasy worker | League members |
| `user:{id}:inbox` | Notifications | Server only | That user |

Channel strings are opaque to NextRelay core; validation is adapter/auth layer.
