package deepgram

import (
	"encoding/json"
	"fmt"
	"net/url"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"go.uber.org/zap"
)

const (
	DeepgramWSURL = "wss://api.deepgram.com/v1/listen"
)

type Config struct {
	APIKey     string
	Language   string
	Model      string
	Punctuate  bool
	Encoding   string
	SampleRate int
	Channels   int
	Interim    bool
}

func DefaultConfig(apiKey string) *Config {
	return &Config{
		APIKey:     apiKey,
		Language:   "en",
		Model:      "nova-2",
		Punctuate:  true,
		Encoding:   "linear16",
		SampleRate: 16000,
		Channels:   1,
		Interim:    true,
	}
}

type TranscriptResult struct {
	Type       string  `json:"type"`
	ChannelIdx int     `json:"channel_index"`
	Duration   float64 `json:"duration"`
	Start      float64 `json:"start"`
	IsFinal    bool    `json:"is_final"`
	Channel    Channel `json:"channel"`
}

type Channel struct {
	Alternatives []Alternative `json:"alternatives"`
}

type Alternative struct {
	Transcript string  `json:"transcript"`
	Confidence float64 `json:"confidence"`
	Words      []Word  `json:"words,omitempty"`
}

type Word struct {
	Word       string  `json:"word"`
	Start      float64 `json:"start"`
	End        float64 `json:"end"`
	Confidence float64 `json:"confidence"`
}

type Client struct {
	config       *Config
	conn         *websocket.Conn
	log          *zap.Logger
	onTranscript func(TranscriptResult)
	onError      func(error)
	mu           sync.Mutex
	connected    bool
	done         chan struct{}
}

func NewClient(config *Config, log *zap.Logger) *Client {
	return &Client{
		config: config,
		log:    log,
		done:   make(chan struct{}),
	}
}

func (c *Client) SetTranscriptHandler(handler func(TranscriptResult)) {
	c.onTranscript = handler
}

func (c *Client) SetErrorHandler(handler func(error)) {
	c.onError = handler
}

func (c *Client) Connect() error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.connected {
		return nil
	}

	u, err := url.Parse(DeepgramWSURL)
	if err != nil {
		return fmt.Errorf("failed to parse URL: %w", err)
	}

	q := u.Query()
	q.Set("language", c.config.Language)
	q.Set("model", c.config.Model)
	q.Set("punctuate", fmt.Sprintf("%t", c.config.Punctuate))
	q.Set("encoding", c.config.Encoding)
	q.Set("sample_rate", fmt.Sprintf("%d", c.config.SampleRate))
	q.Set("channels", fmt.Sprintf("%d", c.config.Channels))
	q.Set("interim_results", fmt.Sprintf("%t", c.config.Interim))
	u.RawQuery = q.Encode()

	c.log.Info("Connecting to Deepgram",
		zap.String("model", c.config.Model),
		zap.String("language", c.config.Language),
	)

	header := make(map[string][]string)
	header["Authorization"] = []string{"Token " + c.config.APIKey}

	dialer := websocket.Dialer{
		HandshakeTimeout: 10 * time.Second,
	}

	conn, _, err := dialer.Dial(u.String(), header)
	if err != nil {
		return fmt.Errorf("failed to connect to Deepgram: %w", err)
	}

	c.conn = conn
	c.connected = true
	c.done = make(chan struct{})

	go c.readLoop()

	c.log.Info("Connected to Deepgram successfully")
	return nil
}

func (c *Client) SendAudio(data []byte) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if !c.connected || c.conn == nil {
		return fmt.Errorf("not connected to Deepgram")
	}

	return c.conn.WriteMessage(websocket.BinaryMessage, data)
}

func (c *Client) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if !c.connected {
		return nil
	}

	c.connected = false
	close(c.done)

	if c.conn != nil {
		c.conn.WriteMessage(websocket.TextMessage, []byte(`{"type": "CloseStream"}`))
		err := c.conn.Close()
		c.conn = nil
		return err
	}

	return nil
}

func (c *Client) IsConnected() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.connected
}

func (c *Client) readLoop() {
	defer func() {
		c.mu.Lock()
		c.connected = false
		c.mu.Unlock()
	}()

	for {
		select {
		case <-c.done:
			return
		default:
			_, message, err := c.conn.ReadMessage()
			if err != nil {
				if websocket.IsUnexpectedCloseError(err, websocket.CloseGoingAway, websocket.CloseNormalClosure) {
					c.log.Error("Deepgram WebSocket error", zap.Error(err))
					if c.onError != nil {
						c.onError(err)
					}
				}
				return
			}

			c.handleMessage(message)
		}
	}
}

func (c *Client) handleMessage(message []byte) {
	var result TranscriptResult
	if err := json.Unmarshal(message, &result); err != nil {
		return
	}

	if result.Type == "Results" && c.onTranscript != nil {
		c.onTranscript(result)
	}
}
