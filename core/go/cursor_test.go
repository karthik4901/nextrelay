package core_test

import (
	"testing"

	"github.com/karthik4901/nextrelay/core/go"
)

func TestShouldDeliverSequence(t *testing.T) {
	env := core.Envelope{Sequence: 5, Cursor: core.Cursor{MatchVersion: 10}}
	after := &core.Cursor{Sequence: 4}
	if !core.ShouldDeliver(env, after) {
		t.Fatal("expected deliver after sequence 4")
	}
	after.Sequence = 5
	if core.ShouldDeliver(env, after) {
		t.Fatal("should not deliver same sequence")
	}
}

func TestShouldDeliverMatchVersionWhenNoSequence(t *testing.T) {
	env := core.Envelope{Sequence: 1, Cursor: core.Cursor{MatchVersion: 8}}
	after := &core.Cursor{MatchVersion: 7}
	if !core.ShouldDeliver(env, after) {
		t.Fatal("expected deliver after match_version 7")
	}
	after.MatchVersion = 8
	if core.ShouldDeliver(env, after) {
		t.Fatal("should not deliver same match_version")
	}
}
