package main

import (
	"context"
	"log"
	"strings"
	"unicode/utf8"

	"github.com/lovoo/goka"
)

// RunBannedWordsProcessor запускает процессор, который маскирует забаненные слова в сообщениях
func RunBannedWordsProcessor(ctx context.Context) {
	processFunc := func(ctx goka.Context, msg any) {
		var (
			bannedWords BannedWords
			message     Message
			ok          bool
		)

		if message, ok = msg.(Message); !ok {
			log.Printf("illegal message type: %T", message)
			return
		}

		currentValue := ctx.Lookup(bannedWordsTopic, bannedWordsKey)

		if currentValue == nil {
			ctx.Emit(filteredMessagesTopic, message.UserID, message)

			return
		}

		if bannedWords, ok = currentValue.(BannedWords); !ok {
			log.Printf("illegal banned words type: %T", currentValue)
			return
		}

		message.Text = maskBannedWords(message.Text, bannedWords.BannedWords)

		ctx.Emit(filteredMessagesTopic, message.UserID, message)
	}

	group := goka.DefineGroup(
		bannedWordsGroup,
		goka.Input(unblockedMessagesTopuc, new(JsonCodec[Message]), processFunc),
		goka.Output(filteredMessagesTopic, new(JsonCodec[Message])),
		goka.Lookup(bannedWordsTopic, new(JsonCodec[BannedWords])),
	)

	tmc := goka.NewTopicManagerConfig()
	tmc.Table.Replication = 1
	tmc.Stream.Replication = 1

	p, err := goka.NewProcessor(brokers, group, goka.WithTopicManagerBuilder(goka.TopicManagerBuilderWithTopicManagerConfig(tmc)))

	if err != nil {
		log.Fatal(err)
	}

	if err = p.Run(ctx); err != nil {
		log.Fatal(err)
	}
}

func maskBannedWords(text string, banned []string) string {
	for _, word := range banned {
		if word == "" {
			continue
		}
		mask := strings.Repeat("*", utf8.RuneCountInString(word))
		text = strings.ReplaceAll(text, word, mask)
	}
	return text
}
