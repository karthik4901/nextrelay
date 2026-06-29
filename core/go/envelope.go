package core

import "time"

// EventType identifies the payload schema inside an Envelope.
type EventType string

const (
	EventScoreUpdated      EventType = "score.updated"
	EventScorecardUpdated  EventType = "scorecard.updated"
	EventMatchPhaseChanged EventType = "match.phase.changed"
	EventFantasyPoints     EventType = "fantasy.points.updated"
	EventNotification      EventType = "notification"
)

// Cursor resumes a subscription after disconnect.
type Cursor struct {
	// Sequence is the last envelope sequence the client processed on this channel.
	Sequence uint64
	// MatchVersion is the last domain version (e.g. cricket match_version).
	MatchVersion uint64
	DeliveryID   string
}

// Envelope is the unit of publish/subscribe on a channel.
type Envelope struct {
	ID         string
	Type       EventType
	Channel    string
	Sequence   uint64
	OccurredAt time.Time
	Cursor     Cursor
	Payload    []byte
}

// ChannelID builds canonical channel strings.
type ChannelID string

// Match returns a live match channel id.
func Match(matchID string) ChannelID {
	return ChannelID("match:" + matchID)
}

// FantasyLeague returns a fantasy league channel id.
func FantasyLeague(leagueID string) ChannelID {
	return ChannelID("fantasy:league:" + leagueID)
}

// UserInbox returns a user notification inbox channel id.
func UserInbox(userID string) ChannelID {
	return ChannelID("user:" + userID + ":inbox")
}

// String returns the wire channel name.
func (c ChannelID) String() string {
	return string(c)
}
