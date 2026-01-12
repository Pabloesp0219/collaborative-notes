package main

import (
	"log"
	"net/http"
	"sync"

	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
)

// Message represents a text change message
type Message struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

var (
	// WebSocket configuration
	upgrader = websocket.Upgrader{
		ReadBufferSize:  1024,
		WriteBufferSize: 1024,
		CheckOrigin: func(r *http.Request) bool {
			return true // Allow all connections (for development)
		},
	}

	// Client management with thread safety
	clients      = make(map[*websocket.Conn]bool)
	clientsMutex = sync.Mutex{}

	// Document state with thread safety
	documentText  = "Start typing your notes here..."
	documentMutex = sync.RWMutex{}
)

// handleWebSocket manages WebSocket connections
func handleWebSocket(c *gin.Context) {
	// Upgrade HTTP connection to WebSocket
	ws, err := upgrader.Upgrade(c.Writer, c.Request, nil)
	if err != nil {
		log.Printf("Error upgrading connection: %v", err)
		return
	}
	defer ws.Close()

	// Register new client
	clientsMutex.Lock()
	clients[ws] = true
	clientsMutex.Unlock()

	// Send current document state to the new client
	documentMutex.RLock()
	initialMsg := Message{
		Type: "init",
		Text: documentText,
	}
	documentMutex.RUnlock()

	if err := ws.WriteJSON(initialMsg); err != nil {
		log.Printf("Error sending initial text: %v", err)
		clientsMutex.Lock()
		delete(clients, ws)
		clientsMutex.Unlock()
		return
	}

	// Message handling loop
	for {
		var msg Message
		if err := ws.ReadJSON(&msg); err != nil {
			log.Printf("Error reading message: %v", err)
			clientsMutex.Lock()
			delete(clients, ws)
			clientsMutex.Unlock()
			break
		}

		// Handle text change message
		if msg.Type == "change" {
			// Update document
			documentMutex.Lock()
			documentText = msg.Text
			documentMutex.Unlock()

			// Broadcast to all other clients
			broadcastTextChange(ws, msg.Text)
		}
	}
}

// broadcastTextChange sends text updates to all clients except the sender
func broadcastTextChange(sender *websocket.Conn, text string) {
	updateMsg := Message{
		Type: "update",
		Text: text,
	}

	clientsMutex.Lock()
	for client := range clients {
		// Skip the sender to avoid echo
		if client == sender {
			continue
		}

		if err := client.WriteJSON(updateMsg); err != nil {
			log.Printf("Error broadcasting message: %v", err)
			client.Close()
			delete(clients, client)
		}
	}
	clientsMutex.Unlock()
}

func main() {
	// Create Gin router with default middleware
	router := gin.Default()

	// Load HTML templates
	router.LoadHTMLGlob("templates/*")

	// Serve static files
	router.Static("/static", "./static")

	// Route for the main page
	router.GET("/", func(c *gin.Context) {
		c.HTML(http.StatusOK, "index.html", nil)
	})

	// WebSocket endpoint
	router.GET("/ws", handleWebSocket)

	// Start server
	log.Println("Server starting on http://localhost:8080")
	router.Run(":8080")
}