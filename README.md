GO-YAAF Valkey Middleware
=================
![Project status](https://img.shields.io/badge/version-1.3-green.svg)
[![Build](https://github.com/go-yaaf/yaaf-common-valkey/actions/workflows/build.yml/badge.svg)](https://github.com/go-yaaf/yaaf-common-valkey/actions/workflows/build.yml)
[![Coverage Status](https://coveralls.io/repos/go-yaaf/yaaf-common-valkey/badge.svg?branch=main&service=github)](https://coveralls.io/github/go-yaaf/yaaf-common-valkey?branch=main)
[![Go Report Card](https://goreportcard.com/badge/github.com/go-yaaf/yaaf-common-valkey)](https://goreportcard.com/report/github.com/go-yaaf/yaaf-common-valkey)
[![GoDoc](https://godoc.org/github.com/go-yaaf/yaaf-common-valkey?status.svg)](https://pkg.go.dev/github.com/go-yaaf/yaaf-common-valkey)
![License](https://img.shields.io/dub/l/vibe-d.svg)


This library contains a [Valkey](https://valkey.io)-based implementation of the following middleware interfaces:
- The messaging patterns defined by the `IMessageBus` interface of the `yaaf-common` library.
- The distributed data cache defined by the `IDataCache` interface of the `yaaf-common` library.

Installation
------------

Use `go get`:

	go get -v -t github.com/go-yaaf/yaaf-common-valkey

Then import the `valkey` package into your own code:

	import "github.com/go-yaaf/yaaf-common-valkey/valkey"


Usage
------------
Connect to Valkey using a connection string:
* `valkey://host:port/db_number`
* `valkeys://host:port/db_number` (TLS)
* `valkey://user:password@host:port/db_number`

> `db_number` is typically in the range 0–15; the default is 0. `redis://`, `rediss://`, and `unix://` URIs are also supported.

```go
package main

import (
	"context"
	"log"

	"github.com/go-yaaf/yaaf-common-valkey/valkey"
)

func main() {
	ctx := context.Background()
	uri := "valkey://localhost:6379/12"

	dc, err := valkey.NewValkeyDataCache(uri)
	if err != nil {
		log.Fatal(err)
	}
	defer func() {
		if err := dc.Close(); err != nil {
			log.Printf("error closing valkey cache: %v", err)
		}
	}()

	if err := dc.Ping(ctx, 5, 5); err != nil {
		log.Fatal(err)
	}
}
```
