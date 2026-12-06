package main

import (
	"context"
	"flag"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"

	"github.com/lovoo/goka"
)

var (
	messagesTopic          goka.Stream = "messages"
	unblockedMessagesTopuc goka.Stream = "unblocked_messages"
	filteredMessagesTopic  goka.Stream = "filtered_messages"
	bannedWordsTopic       goka.Table  = "banned_words_lookup"
	blockedUsersTopic      goka.Table  = "blocked_users_lookup"

	blockedUsersGroup goka.Group = "blocked_users"
	bannedWordsGroup  goka.Group = "banned_words"

	brokers []string = []string{"localhost:9092"}

	bannedWordsKey      string   = "genereal_banned_words"
	wordsUsedInMessages []string = []string{"hello", "kafka", "message", "random", "goka", "stream"}
)

func main() {
	noEmitter := flag.Bool("no-emitter", false, "do not send random messages")
	flag.Parse()

	if raw := os.Getenv("KAFKA_BROKERS"); raw != "" {
		brokers = splitBrokers(raw)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var wg sync.WaitGroup

	workers := 3
	if *noEmitter {
		workers = 2
	}
	wg.Add(workers)

	if !*noEmitter {
		go func() {
			defer wg.Done()
			RunEmitter(ctx)
		}()
	}

	go func() {
		defer wg.Done()
		RunBlockUsersProcessor(ctx)
	}()

	go func() {
		defer wg.Done()
		RunBannedWordsProcessor(ctx)
	}()

	wg.Wait()
}

func splitBrokers(raw string) []string {
	parts := strings.Split(raw, ",")
	brokers := make([]string, 0, len(parts))
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part != "" {
			brokers = append(brokers, part)
		}
	}
	return brokers
}
