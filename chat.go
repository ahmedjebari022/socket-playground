package main

import (
	"fmt"
	"net/http"

	"github.com/gorilla/websocket"
)

type Hub struct {
	Clients    map[Client]bool
	broadcast  chan broadcast
	register   chan Client
	unregister chan Client
}

type Client struct {
	channelID string
	name      string
	conn      *websocket.Conn
	sent      chan []byte
	hub       *Hub
}

type broadcast struct {
	channelID string
	msg       []byte
}

func NewHub() *Hub {
	return &Hub{
		make(map[Client]bool),
		make(chan broadcast),
		make(chan Client),
		make(chan Client),
	}
}

func (h Hub) run() {
	for {
		select {
		case client := <-h.register:
			h.Clients[client] = true
			fmt.Println("client registered %s", client.name)
		case client := <-h.unregister:
			if _, ok := h.Clients[client]; ok {
				h.Clients[client] = false
				fmt.Println("client unregistered %s", client.name)
			}
		case msg := <-h.broadcast:
			for c := range h.Clients {
				if c.channelID == msg.channelID {
					c.sent <- msg.msg
				}
			}
		}
	}
}

func (c *Client) Reader() {
	for {
		_, msg, err := c.conn.ReadMessage()
		if err != nil {

			if websocket.IsCloseError(err) {
				fmt.Println(err.Error())
				c.hub.unregister <- *c
				return
			}
			fmt.Printf("unregisted %s", err.Error())
			return
		}
		c.hub.broadcast <- broadcast{
			channelID: c.channelID,
			msg:       msg,
		}
	}
}

func (c *Client) Writer() {
	for msg := range c.sent {
		err := c.conn.WriteMessage(1, msg)
		if err != nil {
			fmt.Println(err.Error())
		}
	}
}

var upgrader2 = websocket.Upgrader{
	ReadBufferSize:  1024,
	WriteBufferSize: 1024,
}

func (h *Hub) wsChatHandler(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	channelID := r.PathValue("channelId")
	conn, err := upgrader2.Upgrade(w, r, nil)
	if err != nil {
		fmt.Println(err.Error())
	}
	c := Client{
		channelID: channelID,
		name:      name,
		conn:      conn,
		hub:       h,
		sent:      make(chan []byte),
	}
	h.register <- c
	go c.Reader()
	go c.Writer()
}
