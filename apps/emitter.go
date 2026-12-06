package main

import (
	"context"
	"log"
	"math/rand"
	"strings"
	"time"

	"github.com/lovoo/goka"
)

// RunEmitter шлёт случайные сообщения в топик messages, нужен только для удобства разработки, в docker-compose отключается
func RunEmitter(ctx context.Context) {
	emitter, err := goka.NewEmitter(
		brokers,
		messagesTopic,
		new(JsonCodec[Message]),
	)

	if err != nil {
		log.Printf("can not create an emitter: %v", err)
		return
	}

	defer emitter.Finish()

	rng := rand.New(rand.NewSource(time.Now().UnixNano()))
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			msg := Message{
				UserID:       "user-2",
				SourceUserID: "user-1",
				Text:         randomText(rng, wordsUsedInMessages, 3),
			}
			if err := emitter.EmitSync("user-2", msg); err != nil {
				log.Printf("cannot send message: %v", err)
				continue
			}
			log.Printf("sent: %s", msg.Text)
		}
	}
}

func randomText(rng *rand.Rand, words []string, n int) string {
	picked := make([]string, n)

	for i := 0; i < n; i++ {
		picked[i] = words[rng.Intn(len(words))]
	}

	return strings.Join(picked, " ")
}
