package main

import (
	"fmt"
	"log"
	"net/http"

	"github.com/gorilla/websocket"
)

func main() {
	mux := http.NewServeMux()
	serv := http.Server{
		Addr:    ":8081",
		Handler: mux,
	}
	h := NewHub()
	go h.run()
	mux.HandleFunc("GET /ws/{name}/{channelId}", h.wsChatHandler)
	fmt.Println("server connected on port :8081")
	if err := serv.ListenAndServe(); err != nil {
		log.Fatal(err.Error())
	}
}

var upgrader = websocket.Upgrader{
	ReadBufferSize:  1024,
	WriteBufferSize: 1024,
}

func wsHandler(w http.ResponseWriter, r *http.Request) {
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Println(err)
		return
	}
	ch := make(chan []byte)
	go Reader(conn, ch)
	go Writer(conn, ch)
}

func Reader(conn *websocket.Conn, c chan<- []byte) {
	for {
		_, r, err := conn.ReadMessage()
		if err != nil {
			log.Println(err)
			return
		}
		c <- r
	}
}

func Writer(conn *websocket.Conn, c <-chan []byte) {
	for msg := range c {
		conn.WriteMessage(websocket.TextMessage, msg)
	}
}
