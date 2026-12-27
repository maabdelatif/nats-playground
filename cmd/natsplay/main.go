// Command natsplay runs a NATS playground server and a CLI to explore it.
package main

import (
	"os"

	"nats-playground/internal/cli"
)

func main() { os.Exit(cli.Main()) }
