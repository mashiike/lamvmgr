package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"

	"github.com/mashiike/lamvmgr"
)

func main() {
	os.Exit(run())
}

func run() int {
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer cancel()
	return lamvmgr.Run(ctx, os.Args[1:], os.Stdout, os.Stderr)
}
