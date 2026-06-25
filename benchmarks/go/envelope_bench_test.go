package benchmarks

import (
	"encoding/json"
	"testing"

	jsoncodec "github.com/karthik4901/nextrelay/adapters/codec_json/go"
	"github.com/karthik4901/nextrelay/core/go"
)

// BenchmarkJSONEnvelope measures encode size for a typical score delta.
func BenchmarkJSONEnvelope(b *testing.B) {
	codec := jsoncodec.New()
	delta := map[string]any{
		"runs": 42, "wickets": 2, "overs": 10, "balls": 3,
		"match_version": 88, "current_over_balls": []string{"1", "4", "6"},
	}
	payload, _ := json.Marshal(delta)
	env := core.Envelope{
		ID: "bench", Type: core.EventScoreUpdated,
		Channel: "match:bench", Payload: payload,
	}
	b.ResetTimer()
	var size int
	for i := 0; i < b.N; i++ {
		data, err := codec.Marshal(env)
		if err != nil {
			b.Fatal(err)
		}
		size = len(data)
	}
	b.ReportMetric(float64(size), "bytes/op")
}
