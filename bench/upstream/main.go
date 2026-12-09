// File: bench/upstream/main.go
// Author: Asifur Rahman
// Purpose: A minimal, fast upstream for load tests, so they measure floodGate and not the API behind it.

// Command upstream answers every request at once with a small JSON body.
// Load tests put it behind floodGate, and also hit it directly, so the
// difference between the two is what floodGate adds.
package main

import (
	"flag"
	"log"
	"net/http"
	"strconv"
	"time"
)

var body = []byte(`{"ok":true,"market":"bench","value":123456}` + "\n")

func main() {
	listen := flag.String("listen", "127.0.0.1:9090", "address to listen on")
	flag.Parse()

	length := strconv.Itoa(len(body))
	srv := &http.Server{
		Addr: *listen,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			h := w.Header()
			h["Content-Type"] = []string{"application/json"}
			h["Content-Length"] = []string{length}
			_, _ = w.Write(body)
		}),
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       120 * time.Second,
	}
	log.Printf("bench upstream listening on %s", *listen)
	log.Fatal(srv.ListenAndServe())
}
