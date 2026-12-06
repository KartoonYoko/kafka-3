package main

import (
	"context"
	"log"

	"github.com/lovoo/goka"
)

// RunBlockUsersProcessor запускает процессор, который фильтрует сообщения от заблокированных пользователей
func RunBlockUsersProcessor(ctx context.Context) {
	processFunc := func(ctx goka.Context, msg any) {
		var (
			message Message
			ok      bool
		)

		if message, ok = msg.(Message); !ok {
			log.Printf("illegal message type: %T", msg)
			return
		}

		var blocked_users BlockedUsers

		currentBlockedUsers := ctx.Lookup(blockedUsersTopic, message.UserID)

		if currentBlockedUsers == nil {
			ctx.Emit(unblockedMessagesTopuc, message.UserID, message)

			return
		}

		if blocked_users, ok = currentBlockedUsers.(BlockedUsers); !ok {
			log.Printf("illegal blocked users type: %T", currentBlockedUsers)
			return
		}

		if _, ok = blocked_users.BlockedUsersIDs[message.SourceUserID]; ok {
			log.Printf("user \"%s\" tried to send message to user \"%s\", but he was blocked", message.SourceUserID, message.UserID)
			return
		}

		ctx.Emit(unblockedMessagesTopuc, message.UserID, message)
	}

	group := goka.DefineGroup(
		blockedUsersGroup,
		goka.Input(messagesTopic, new(JsonCodec[Message]), processFunc),
		goka.Output(unblockedMessagesTopuc, new(JsonCodec[Message])),
		goka.Lookup(blockedUsersTopic, new(JsonCodec[BlockedUsers])),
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
