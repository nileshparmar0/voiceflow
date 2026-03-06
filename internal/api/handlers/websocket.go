package handlers

import (
	"encoding/base64"
	"encoding/json"
	"net/http"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
	"github.com/nileshparmar0/voiceflow/internal/providers/deepgram"
	"github.com/nileshparmar0/voiceflow/internal/service"
	"go.uber.org/zap"
)

var upgrader = websocket.Upgrader{
	ReadBufferSize:  1024,
	WriteBufferSize: 1024,
	CheckOrigin: func(r *http.Request) bool {
		return true
	},
}

type WebSocketHandler struct {
	hub           *service.WebSocketHub
	log           *zap.Logger
	deepgramKey   string
	activeStreams map[string]*deepgram.Client
	streamsMu     sync.RWMutex
}

func NewWebSocketHandler(hub *service.WebSocketHub, log *zap.Logger, deepgramKey string) *WebSocketHandler {
	return &WebSocketHandler{
		hub:           hub,
		log:           log,
		deepgramKey:   deepgramKey,
		activeStreams: make(map[string]*deepgram.Client),
	}
}

type WSMessage struct {
	Type      string          `json:"type"`
	Payload   json.RawMessage `json:"payload,omitempty"`
	Timestamp string          `json:"timestamp"`
}

type AudioChunk struct {
	Data     string `json:"data"`
	Sequence int    `json:"sequence"`
}

type TranscriptResponse struct {
	Text       string  `json:"text"`
	Confidence float64 `json:"confidence"`
	IsFinal    bool    `json:"is_final"`
	LatencyMs  int64   `json:"latency_ms"`
	Start      float64 `json:"start"`
	Duration   float64 `json:"duration"`
}

type StreamConfig struct {
	Language   string `json:"language"`
	Model      string `json:"model"`
	SampleRate int    `json:"sample_rate"`
	Encoding   string `json:"encoding"`
}

type ErrorMessage struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

func (h *WebSocketHandler) HandleWebSocket(c *gin.Context) {
	apiKey := c.Query("api_key")
	if apiKey == "" {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "api_key query parameter required"})
		return
	}

	userID := "user_" + apiKey[:8]

	conn, err := upgrader.Upgrade(c.Writer, c.Request, nil)
	if err != nil {
		h.log.Error("Failed to upgrade connection", zap.Error(err))
		return
	}

	h.log.Info("WebSocket connection established",
		zap.String("user_id", userID),
		zap.String("remote_addr", c.ClientIP()),
	)

	client := h.hub.RegisterClient(conn, userID)

	h.sendMessage(client, "connected", map[string]string{
		"client_id": client.ID,
		"message":   "Connected to VoiceFlow",
		"status":    "ready",
	})

	go h.writePump(client)
	go h.readPump(client)
}

func (h *WebSocketHandler) readPump(client *service.Client) {
	defer func() {
		h.cleanupClient(client)
		h.log.Info("Read pump closed", zap.String("client_id", client.ID))
	}()

	client.Conn.SetReadDeadline(time.Now().Add(60 * time.Second))
	client.Conn.SetPongHandler(func(string) error {
		client.Conn.SetReadDeadline(time.Now().Add(60 * time.Second))
		return nil
	})

	for {
		messageType, message, err := client.Conn.ReadMessage()
		if err != nil {
			if websocket.IsUnexpectedCloseError(err, websocket.CloseGoingAway, websocket.CloseAbnormalClosure) {
				h.log.Error("WebSocket read error", zap.String("client_id", client.ID), zap.Error(err))
			}
			break
		}

		if messageType == websocket.TextMessage {
			h.handleTextMessage(client, message)
		} else if messageType == websocket.BinaryMessage {
			h.handleBinaryMessage(client, message)
		}
	}
}

func (h *WebSocketHandler) writePump(client *service.Client) {
	ticker := time.NewTicker(30 * time.Second)
	defer func() {
		ticker.Stop()
		client.Conn.Close()
		h.log.Info("Write pump closed", zap.String("client_id", client.ID))
	}()

	for {
		select {
		case message, ok := <-client.Send:
			client.Conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
			if !ok {
				client.Conn.WriteMessage(websocket.CloseMessage, []byte{})
				return
			}

			if err := client.WriteMessage(websocket.TextMessage, message); err != nil {
				h.log.Error("WebSocket write error", zap.String("client_id", client.ID), zap.Error(err))
				return
			}

		case <-ticker.C:
			client.Conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
			if err := client.WriteMessage(websocket.PingMessage, nil); err != nil {
				return
			}
		}
	}
}

func (h *WebSocketHandler) handleTextMessage(client *service.Client, message []byte) {
	var msg WSMessage
	if err := json.Unmarshal(message, &msg); err != nil {
		h.sendError(client, "invalid_json", "Failed to parse message")
		return
	}

	h.log.Debug("Received message", zap.String("client_id", client.ID), zap.String("type", msg.Type))

	switch msg.Type {
	case "ping":
		h.sendMessage(client, "pong", nil)
	case "start_stream":
		h.handleStartStream(client, msg.Payload)
	case "end_stream":
		h.handleEndStream(client)
	case "audio_chunk":
		h.handleAudioChunk(client, msg.Payload)
	default:
		h.sendError(client, "unknown_type", "Unknown message type: "+msg.Type)
	}
}

func (h *WebSocketHandler) handleBinaryMessage(client *service.Client, data []byte) {
	h.streamsMu.RLock()
	dgClient, exists := h.activeStreams[client.ID]
	h.streamsMu.RUnlock()

	if !exists || dgClient == nil {
		h.sendError(client, "no_stream", "No active stream. Send start_stream first.")
		return
	}

	if err := dgClient.SendAudio(data); err != nil {
		h.log.Error("Failed to send audio to Deepgram", zap.String("client_id", client.ID), zap.Error(err))
		h.sendError(client, "deepgram_error", "Failed to send audio")
	}
}

func (h *WebSocketHandler) handleStartStream(client *service.Client, payload json.RawMessage) {
	var config StreamConfig
	if payload != nil {
		json.Unmarshal(payload, &config)
	}

	if config.Language == "" {
		config.Language = "en"
	}
	if config.Model == "" {
		config.Model = "nova-2"
	}
	if config.SampleRate == 0 {
		config.SampleRate = 16000
	}
	if config.Encoding == "" {
		config.Encoding = "linear16"
	}

	if h.deepgramKey == "" {
		h.sendError(client, "config_error", "Deepgram API key not configured")
		return
	}

	dgConfig := &deepgram.Config{
		APIKey:     h.deepgramKey,
		Language:   config.Language,
		Model:      config.Model,
		Punctuate:  true,
		Encoding:   config.Encoding,
		SampleRate: config.SampleRate,
		Channels:   1,
		Interim:    true,
	}

	dgClient := deepgram.NewClient(dgConfig, h.log)

	startTime := time.Now()
	dgClient.SetTranscriptHandler(func(result deepgram.TranscriptResult) {
		if len(result.Channel.Alternatives) > 0 {
			alt := result.Channel.Alternatives[0]
			if alt.Transcript != "" {
				latency := time.Since(startTime).Milliseconds()

				h.sendMessage(client, "transcript", TranscriptResponse{
					Text:       alt.Transcript,
					Confidence: alt.Confidence,
					IsFinal:    result.IsFinal,
					LatencyMs:  latency,
					Start:      result.Start,
					Duration:   result.Duration,
				})

				startTime = time.Now()
			}
		}
	})

	dgClient.SetErrorHandler(func(err error) {
		h.log.Error("Deepgram error", zap.String("client_id", client.ID), zap.Error(err))
		h.sendError(client, "deepgram_error", err.Error())
	})

	if err := dgClient.Connect(); err != nil {
		h.log.Error("Failed to connect to Deepgram", zap.String("client_id", client.ID), zap.Error(err))
		h.sendError(client, "deepgram_connect_error", "Failed to connect to Deepgram: "+err.Error())
		return
	}

	h.streamsMu.Lock()
	h.activeStreams[client.ID] = dgClient
	h.streamsMu.Unlock()

	h.log.Info("Stream started with Deepgram",
		zap.String("client_id", client.ID),
		zap.String("language", config.Language),
		zap.String("model", config.Model),
	)

	h.sendMessage(client, "stream_started", map[string]interface{}{
		"session_id":  client.ID,
		"status":      "connected",
		"language":    config.Language,
		"model":       config.Model,
		"sample_rate": config.SampleRate,
		"encoding":    config.Encoding,
	})
}

func (h *WebSocketHandler) handleEndStream(client *service.Client) {
	h.streamsMu.Lock()
	dgClient, exists := h.activeStreams[client.ID]
	if exists {
		delete(h.activeStreams, client.ID)
	}
	h.streamsMu.Unlock()

	if dgClient != nil {
		dgClient.Close()
	}

	h.log.Info("Stream ended", zap.String("client_id", client.ID))

	h.sendMessage(client, "stream_ended", map[string]string{
		"session_id": client.ID,
		"status":     "completed",
	})
}

func (h *WebSocketHandler) handleAudioChunk(client *service.Client, payload json.RawMessage) {
	var chunk AudioChunk
	if err := json.Unmarshal(payload, &chunk); err != nil {
		h.sendError(client, "invalid_audio", "Failed to parse audio chunk")
		return
	}

	audioData, err := base64.StdEncoding.DecodeString(chunk.Data)
	if err != nil {
		h.sendError(client, "invalid_base64", "Failed to decode audio data")
		return
	}

	h.streamsMu.RLock()
	dgClient, exists := h.activeStreams[client.ID]
	h.streamsMu.RUnlock()

	if !exists || dgClient == nil {
		h.sendError(client, "no_stream", "No active stream. Send start_stream first.")
		return
	}

	if err := dgClient.SendAudio(audioData); err != nil {
		h.sendError(client, "deepgram_error", "Failed to send audio")
	}
}

func (h *WebSocketHandler) cleanupClient(client *service.Client) {
	h.streamsMu.Lock()
	dgClient, exists := h.activeStreams[client.ID]
	if exists {
		delete(h.activeStreams, client.ID)
	}
	h.streamsMu.Unlock()

	if dgClient != nil {
		dgClient.Close()
	}

	client.Close()
}

func (h *WebSocketHandler) sendMessage(client *service.Client, msgType string, payload interface{}) {
	response := WSMessage{
		Type:      msgType,
		Timestamp: time.Now().UTC().Format(time.RFC3339),
	}

	if payload != nil {
		payloadBytes, _ := json.Marshal(payload)
		response.Payload = payloadBytes
	}

	data, _ := json.Marshal(response)
	client.Send <- data
}

func (h *WebSocketHandler) sendError(client *service.Client, code, message string) {
	h.sendMessage(client, "error", ErrorMessage{
		Code:    code,
		Message: message,
	})
}

func (h *WebSocketHandler) GetStats(c *gin.Context) {
	h.streamsMu.RLock()
	activeStreams := len(h.activeStreams)
	h.streamsMu.RUnlock()

	c.JSON(http.StatusOK, gin.H{
		"active_connections": h.hub.GetClientCount(),
		"active_streams":     activeStreams,
		"timestamp":          time.Now().UTC().Format(time.RFC3339),
	})
}
