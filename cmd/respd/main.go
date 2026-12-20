// Command respd is a Redis-compatible in-memory data store.
//
//	respd -addr :6380 -aof appendonly.aof -appendfsync everysec
//
// Any Redis client works: redis-cli -p 6380 SET greeting hello
package main

import (
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/b17w1z4rd/respd/server"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:6380", "listen address")
	aofPath := flag.String("aof", "", "append-only file path (empty = no persistence)")
	fsync := flag.String("appendfsync", "everysec", "always | everysec | no")
	flag.Parse()

	s, err := server.New(server.Config{Addr: *addr, AOFPath: *aofPath, AOFFsync: *fsync})
	if err != nil {
		log.Fatal(err)
	}
	if err := s.Listen(); err != nil {
		log.Fatal(err)
	}
	log.Printf("respd ready on %s", s.Addr())
	go func() {
		ch := make(chan os.Signal, 1)
		signal.Notify(ch, syscall.SIGINT, syscall.SIGTERM)
		<-ch
		log.Print("respd: shutting down")
		s.Close()
	}()
	if err := s.Serve(); err != nil {
		log.Fatal(err)
	}
}
