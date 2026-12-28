//
// Integration tests of Valkey consumer - producer
//

package test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/go-yaaf/yaaf-common-valkey/valkey"
	"github.com/go-yaaf/yaaf-common/messaging"
)

// This test is used to run message producer and message consumer
// You must run the docker-compose.yml to run Valkey instance in order to run these tests

var ValkeyURI = "valkey://localhost:6379"
var ValkeyTopic = "hero"

func TestValkeyProducer(t *testing.T) {
	skipCI(t)

	cli, err := valkey.NewValkeyMessageBus(ValkeyURI)
	if err != nil {
		panic(any(err))
	}

	ctx := context.Background()
	if er := cli.Ping(ctx, 5, 5); er != nil {
		fmt.Println("error pinging database")
		panic(any(er))
	}

	prod, er2 := cli.CreateProducer(ctx, ValkeyTopic)
	if er2 != nil {
		fmt.Println("error creating producer")
		panic(any(er2))
	}

	// Run in loop and produce heroes every 500 milli
	count := 0
	for {
		count++

		msg := GetRandomHeroMessage(ValkeyTopic)
		fmt.Printf("%d: creating hero: %s [%s] \n", count, msg.Addressee(), msg.SessionId())
		if er := prod.Publish(ctx, msg); er != nil {
			panic(any(er))
		}
		time.Sleep(time.Millisecond * 500)
	}
}

func TestValkeyConsumer(t *testing.T) {
	skipCI(t)

	cli, err := valkey.NewValkeyMessageBus(ValkeyURI)
	if err != nil {
		panic(any(err))
	}

	ctx := context.Background()
	if er := cli.Ping(ctx, 5, 5); er != nil {
		fmt.Println("error pinging database")
		panic(any(er))
	}

	cons, er2 := cli.CreateConsumer(ctx, "subscription", NewHeroMessage, ValkeyTopic)
	if er2 != nil {
		fmt.Println("error creating consumer")
		panic(any(er2))
	}

	// Run in loop and consume heroes
	count := 0

	for {
		count++

		if msg, er3 := cons.Read(ctx, time.Hour); er3 != nil {
			fmt.Printf("error reading message: %s \n", er3.Error())
			panic(any(er3))
		} else {
			fmt.Printf("%d: CONSUME hero: %s [%s]\n", count, msg.Addressee(), msg.SessionId())
		}
	}
}

func TestValkeyProducerConsumer(t *testing.T) {
	skipCI(t)

	cli, err := valkey.NewValkeyMessageBus(ValkeyURI)
	if err != nil {
		panic(any(err))
	}

	ctx := context.Background()
	if er := cli.Ping(ctx, 5, 5); er != nil {
		fmt.Println("error pinging database")
		panic(any(er))
	}

	prod, er2 := cli.CreateProducer(ctx, ValkeyTopic)
	if er2 != nil {
		fmt.Println("error creating producer")
		panic(any(er2))
	}

	// Listen to topic
	cb := func(msg messaging.IMessage) bool {
		fmt.Printf("CONSUME hero: %s [%s]\n", msg.Addressee(), msg.SessionId())
		return true
	}

	if sub, er := cli.Subscribe(ctx, "subscriber", NewHeroMessage, cb, ValkeyTopic); er != nil {
		panic(any(er))
	} else {
		fmt.Println("Subscribe to topic returns", sub)
	}

	// Run in loop and produce heroes every 500 milli
	count := 0
	for {
		count++

		msg := GetRandomHeroMessage(ValkeyTopic)
		fmt.Printf("%d: creating hero: %s [%s] \n", count, msg.Addressee(), msg.SessionId())
		if er := prod.Publish(ctx, msg); er != nil {
			panic(any(er))
		}
		time.Sleep(time.Millisecond * 500)
	}
}
