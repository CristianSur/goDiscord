package main

import (
	"crypto/tls"
	"log"
	"net"
	"net/http"
	"time"

	"github.com/gorilla/websocket"
)

var upgrader = websocket.Upgrader{
	ReadBufferSize:  1024,
	WriteBufferSize: 1024,
	CheckOrigin:     func(r *http.Request) bool { return true },
}

func serveWS(hub *Hub, w http.ResponseWriter, r *http.Request) {
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Println("upgrade error:", err)
		return
	}

	id := r.URL.Query().Get("id")
	name := r.URL.Query().Get("name")
	if id == "" {
		id = generateID()
	}
	if name == "" {
		name = GenerateRandomName()
	}

	client := &Client{
		id:   id,
		name: name,
		conn: conn,
		send: make(chan []byte, 256),
		hub:  hub,
	}

	hub.Register(client)

	// Send the assigned identity back
	sendToClient(client, WSMessage{
		Type:     MsgUserUpdate,
		UserID:   client.id,
		UserName: client.name,
	})

	go client.writePump()
	go client.readPump()
}

func (c *Client) readPump() {
	defer func() {
		c.hub.Unregister(c)
		c.conn.Close()
	}()

	c.conn.SetReadLimit(64 * 1024)
	c.conn.SetReadDeadline(time.Now().Add(60 * time.Second))
	c.conn.SetPongHandler(func(string) error {
		c.conn.SetReadDeadline(time.Now().Add(60 * time.Second))
		return nil
	})

	for {
		_, message, err := c.conn.ReadMessage()
		if err != nil {
			break
		}
		c.hub.HandleMessage(c, message)
	}
}

func (c *Client) writePump() {
	ticker := time.NewTicker(30 * time.Second)
	defer func() {
		ticker.Stop()
		c.conn.Close()
	}()

	for {
		select {
		case message, ok := <-c.send:
			c.conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
			if !ok {
				c.conn.WriteMessage(websocket.CloseMessage, []byte{})
				return
			}
			if err := c.conn.WriteMessage(websocket.TextMessage, message); err != nil {
				return
			}
		case <-ticker.C:
			c.conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
			if err := c.conn.WriteMessage(websocket.PingMessage, nil); err != nil {
				return
			}
		}
	}
}

func getLocalIP() string {
	addrs, err := net.InterfaceAddrs()
	if err != nil {
		return "localhost"
	}
	for _, addr := range addrs {
		if ipNet, ok := addr.(*net.IPNet); ok && !ipNet.IP.IsLoopback() && ipNet.IP.To4() != nil {
			return ipNet.IP.String()
		}
	}
	return "localhost"
}

func main() {
	hub := NewHub()

	mux := http.NewServeMux()
	mux.Handle("/", http.FileServer(http.Dir("static")))
	mux.HandleFunc("/ws", func(w http.ResponseWriter, r *http.Request) {
		serveWS(hub, w, r)
	})

	cert, err := generateSelfSignedCert()
	if err != nil {
		log.Fatal("Failed to generate certificate: ", err)
	}

	localIP := getLocalIP()

	// HTTP on :8080 — serves the full app (needed for iOS local network)
	go func() {
		log.Printf("HTTP  on http://localhost:8080")
		if err := http.ListenAndServe(":8080", mux); err != nil {
			log.Printf("HTTP server error: %v", err)
		}
	}()

	// HTTPS on :8443 — needed for microphone access from non-localhost
	server := &http.Server{
		Addr:    ":8443",
		Handler: mux,
		TLSConfig: &tls.Config{
			Certificates: []tls.Certificate{cert},
		},
	}

	log.Printf("Server starting on:")
	log.Printf("  Local:        https://localhost:8443")
	log.Printf("  Network HTTP: http://%s:8080  (chat only)", localIP)
	log.Printf("  Network TLS:  https://%s:8443 (chat + audio calls)", localIP)

	if err := server.ListenAndServeTLS("", ""); err != nil {
		log.Fatal("ListenAndServeTLS: ", err)
	}
}
