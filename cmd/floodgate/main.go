// File: cmd/floodgate/main.go
// Author: Asifur Rahman
// Purpose: Entry point for the floodGate gateway. For now it only prints its version.

// Command floodgate is a rate-limiting reverse proxy.
package main

import (
	"flag"
	"fmt"
	"os"
)

// version is overwritten at build time with -ldflags "-X main.version=...",
// so a running binary can say exactly which commit it came from.
var version = "dev"

func main() {
	showVersion := flag.Bool("version", false, "print the version and exit")
	flag.Parse()

	if *showVersion {
		fmt.Println("floodGate", version)
		return
	}

	fmt.Fprintln(os.Stderr, "floodGate", version, "(gateway not implemented yet)")
}
