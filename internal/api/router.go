package api

import (
	"time"

	"github.com/gin-contrib/cors"
	"github.com/gin-gonic/gin"
	"github.com/nileshparmar0/voiceflow/internal/api/handlers"
	"github.com/nileshparmar0/voiceflow/internal/config"
	"github.com/nileshparmar0/voiceflow/internal/repository/redis"
	"github.com/nileshparmar0/voiceflow/internal/service"
	"go.uber.org/zap"
	"gorm.io/gorm"
)

type Router struct {
	engine *gin.Engine
	db     *gorm.DB
	redis  *redis.Client
	config *config.Config
	log    *zap.Logger
	wsHub  *service.WebSocketHub
}

func NewRouter(db *gorm.DB, redisClient *redis.Client, cfg *config.Config, log *zap.Logger) *Router {
	if cfg.Server.Env == "production" {
		gin.SetMode(gin.ReleaseMode)
	}

	engine := gin.New()
	engine.Use(gin.Recovery())
	engine.Use(gin.Logger())

	engine.Use(cors.New(cors.Config{
		AllowOrigins:     []string{"*"},
		AllowMethods:     []string{"GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"},
		AllowHeaders:     []string{"Origin", "Content-Type", "Accept", "Authorization", "X-API-Key"},
		ExposeHeaders:    []string{"Content-Length"},
		AllowCredentials: true,
		MaxAge:           12 * time.Hour,
	}))

	wsHub := service.NewWebSocketHub(log)
	go wsHub.Run()

	router := &Router{
		engine: engine,
		db:     db,
		redis:  redisClient,
		config: cfg,
		log:    log,
		wsHub:  wsHub,
	}

	router.setupRoutes()
	return router
}

func (r *Router) setupRoutes() {
	healthHandler := handlers.NewHealthHandler(r.db, r.redis, r.log)
	
	// Pass Deepgram API key to WebSocket handler
	wsHandler := handlers.NewWebSocketHandler(r.wsHub, r.log, r.config.Deepgram.APIKey)

	health := r.engine.Group("/health")
	{
		health.GET("", healthHandler.Health)
		health.GET("/live", healthHandler.Live)
		health.GET("/ready", healthHandler.Ready)
	}

	v1 := r.engine.Group("/api/v1")
	{
		v1.GET("/", func(c *gin.Context) {
			c.JSON(200, gin.H{
				"message": "Welcome to VoiceFlow API v1",
				"version": "1.0.0",
				"endpoints": map[string]string{
					"health":    "/health",
					"websocket": "/ws/stream?api_key=YOUR_KEY",
					"ws_stats":  "/ws/stats",
				},
			})
		})
	}

	ws := r.engine.Group("/ws")
	{
		ws.GET("/stream", wsHandler.HandleWebSocket)
		ws.GET("/stats", wsHandler.GetStats)
	}
}

func (r *Router) Run(addr string) error {
	r.log.Info("Starting HTTP server", zap.String("address", addr))
	return r.engine.Run(addr)
}

func (r *Router) Engine() *gin.Engine {
	return r.engine
}