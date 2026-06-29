package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"

	memory "github.com/karthik4901/nextrelay/adapters/broker_memory/go"
	jsoncodec "github.com/karthik4901/nextrelay/adapters/codec_json/go"
	"github.com/karthik4901/nextrelay/core/go"
	"github.com/karthik4901/nextrelay/sdk-go/nextrelay"
)

func main() {
	broker := memory.NewBroker(16)
	client, err := nextrelay.Connect(context.Background(), nextrelay.Config{
		Broker: broker,
		Codec:  jsoncodec.New(),
	})
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sub, err := client.Subscribe(ctx, nextrelay.SubscribeRequest{
		Channel: core.Match("demo"),
	})
	if err != nil {
		log.Fatal(err)
	}

	go func() {
		payload, _ := json.Marshal(map[string]any{"runs": 4, "wickets": 0})
		_ = client.Publish(context.Background(), core.Envelope{
			ID: "1", Type: core.EventScoreUpdated,
			Channel:    core.Match("demo").String(),
			OccurredAt: time.Now().UTC(), Payload: payload,
		})
	}()

	for env := range sub.Events() {
		fmt.Printf("received %s seq=%d payload=%s\n", env.Type, env.Sequence, string(env.Payload))
		break
	}
}
