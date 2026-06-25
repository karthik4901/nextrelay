package main

import (
	"io"
	"log"
	"net/http"
	"sync"

	memory "github.com/karthik4901/nextrelay/adapters/broker_memory/go"
	jsoncodec "github.com/karthik4901/nextrelay/adapters/codec_json/go"
	"github.com/karthik4901/nextrelay/core/go"
)

// nextrelay-node: WebSocket fanout server backed by in-memory broker (dev).
// Production: replace broker with NATS consumer pool.

var (
	broker = memory.NewBroker(256)
	codec  = jsoncodec.New()
	clients sync.Map
)

func main() {
	http.HandleFunc("/health", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	http.HandleFunc("/ws", handleWS)
	http.HandleFunc("/publish", handlePublish)
	log.Println("nextrelay-node listening :8090")
	log.Fatal(http.ListenAndServe(":8090", nil))
}

func handlePublish(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST only", http.StatusMethodNotAllowed)
		return
	}
	var env core.Envelope
	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	env, err = codec.Unmarshal(body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if err := broker.Publish(r.Context(), env); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.WriteHeader(http.StatusAccepted)
}

func handleWS(w http.ResponseWriter, r *http.Request) {
	channel := r.URL.Query().Get("channel")
	if channel == "" {
		http.Error(w, "channel required", http.StatusBadRequest)
		return
	}
	// SSE fallback for browsers without WS upgrade in minimal node
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")

	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}

	ctx := r.Context()
	events, err := broker.Subscribe(ctx, core.ChannelID(channel), nil)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	for {
		select {
		case env, open := <-events:
			if !open {
				return
			}
			data, _ := codec.Marshal(env)
			_, _ = w.Write([]byte("data: "))
			_, _ = w.Write(data)
			_, _ = w.Write([]byte("\n\n"))
			flusher.Flush()
		case <-ctx.Done():
			return
		}
	}
}
