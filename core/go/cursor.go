package core

// ShouldDeliver reports whether env should be delivered when resuming after c.
//
// Transport-level replay uses envelope Sequence when c.Sequence > 0.
// Domain-level replay uses env.Cursor.MatchVersion when c.Sequence == 0 and
// c.MatchVersion > 0. See docs/CURSORS.md.
func ShouldDeliver(env Envelope, after *Cursor) bool {
	if after == nil {
		return true
	}
	if after.Sequence > 0 {
		return env.Sequence > after.Sequence
	}
	if after.MatchVersion > 0 {
		return env.Cursor.MatchVersion > after.MatchVersion
	}
	return true
}
