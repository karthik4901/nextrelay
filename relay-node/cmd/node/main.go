package main

import (
	"context"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	memory "github.com/karthik4901/nextrelay/adapters/broker_memory/go"
	natsbroker "github.com/karthik4901/nextrelay/adapters/broker_nats/go"
	jsoncodec "github.com/karthik4901/nextrelay/adapters/codec_json/go"
	"github.com/karthik4901/nextrelay/core/go"
	"github.com/karthik4901/nextrelay/ports/go"
)

// nextrelay-node: SSE fanout server. Uses in-memory broker locally; NATS when NATS_URL is set.

type node struct {
	broker        ports.Broker
	codec         ports.Codec
	publishSecret string
	visibilityURL string
}

func main() {
	n, err := newNode()
	if err != nil {
		log.Fatal(err)
	}
	defer n.broker.Close()

	mux := http.NewServeMux()
	mux.HandleFunc("/health", n.handleHealth)
	mux.HandleFunc("/sse", n.handleSSE)
	mux.HandleFunc("/ws", n.handleWSAlias)
	mux.HandleFunc("/publish", n.handlePublish)

	addr := envOr("LISTEN_ADDR", "")
	if addr == "" {
		if p := os.Getenv("PORT"); p != "" {
			addr = ":" + p
		} else {
			addr = ":8090"
		}
	}
	log.Printf("nextrelay-node listening %s (broker=%T)", addr, n.broker)
	if n.publishSecret == "" {
		log.Println("warning: NEXTRELAY_PUBLISH_SECRET unset — /publish accepts any caller (dev only)")
	}

	srv := &http.Server{Addr: addr, Handler: mux}
	go func() {
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatal(err)
		}
	}()

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	<-sig
	_ = srv.Shutdown(context.Background())
}

/*
Configure visibility identically for both brokers. The health endpoint
stays independent of the API so the two services can start together.
*/
func newNode() (*node, error) {
	codec := jsoncodec.New()
	secret := os.Getenv("NEXTRELAY_PUBLISH_SECRET")

	if url := os.Getenv("NATS_URL"); url != "" {
		b, err := natsbroker.Connect(natsbroker.Config{URL: url, Codec: codec})
		if err != nil {
			return nil, err
		}
		log.Printf("using NATS broker at %s", url)
		return &node{broker: b, codec: codec, publishSecret: secret, visibilityURL: os.Getenv("NEXTRELAY_VISIBILITY_URL")}, nil
	}

	log.Println("using in-memory broker (single-node dev only)")
	return &node{broker: memory.NewBroker(256), codec: codec, publishSecret: secret, visibilityURL: os.Getenv("NEXTRELAY_VISIBILITY_URL")}, nil
}

func (n *node) handleHealth(w http.ResponseWriter, _ *http.Request) {
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok"))
}

// handleWSAlias keeps backward compatibility; /sse is the canonical subscribe path.
func (n *node) handleWSAlias(w http.ResponseWriter, r *http.Request) {
	log.Println("deprecated: use GET /sse (not /ws) for SSE subscribe")
	n.handleSSE(w, r)
}

/*
Check public visibility before subscribing and again just before every
write, including events that were already queued when access changed.
*/
func (n *node) handleSSE(w http.ResponseWriter, r *http.Request) {
	channel := r.URL.Query().Get("channel")
	w.Header().Set("Access-Control-Allow-Origin", "*")
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", "GET")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if !publicChannel(channel) || !n.allowed(r.Context(), visibilityRequest{Channel: channel}) {
		http.Error(w, "channel unavailable", http.StatusForbidden)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Connection", "keep-alive")

	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}

	after := parseAfterCursor(r)
	ctx := r.Context()
	events, err := n.broker.Subscribe(ctx, core.ChannelID(channel), after)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	w.WriteHeader(http.StatusOK)
	flusher.Flush()
	for {
		select {
		case env, open := <-events:
			if !open {
				return
			}
			check, valid := deliveryCheck(channel, env)
			if !valid {
				continue
			}
			data, err := n.codec.Marshal(env)
			if err != nil {
				continue
			}
			if !n.allowed(ctx, check) {
				return
			}
			if _, err := fmt.Fprintf(w, "data: %s\n\n", data); err != nil {
				return
			}
			flusher.Flush()
		case <-ctx.Done():
			return
		}
	}
}

func (n *node) handlePublish(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST only", http.StatusMethodNotAllowed)
		return
	}
	if !n.authorizePublish(r) {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	env, err := n.codec.Unmarshal(body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if err := n.broker.Publish(r.Context(), env); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.WriteHeader(http.StatusAccepted)
}

func (n *node) authorizePublish(r *http.Request) bool {
	if n.publishSecret == "" {
		return true
	}
	return r.Header.Get("X-NextRelay-Secret") == n.publishSecret
}

func parseAfterCursor(r *http.Request) *core.Cursor {
	seq := r.URL.Query().Get("after_sequence")
	mv := r.URL.Query().Get("after_match_version")
	if seq == "" && mv == "" {
		return nil
	}
	var c core.Cursor
	if seq != "" {
		var v uint64
		if _, err := fmt.Sscanf(seq, "%d", &v); err == nil {
			c.Sequence = v
		}
	}
	if mv != "" {
		var v uint64
		if _, err := fmt.Sscanf(mv, "%d", &v); err == nil {
			c.MatchVersion = v
		}
	}
	return &c
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
