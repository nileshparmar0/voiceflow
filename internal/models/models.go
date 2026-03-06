package models

import (
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"
)

type BaseModel struct {
	ID        uuid.UUID      `gorm:"type:uuid;primary_key;default:gen_random_uuid()" json:"id"`
	CreatedAt time.Time      `json:"created_at"`
	UpdatedAt time.Time      `json:"updated_at"`
	DeletedAt gorm.DeletedAt `gorm:"index" json:"-"`
}

type User struct {
	BaseModel
	Email      string `gorm:"uniqueIndex;size:255;not null" json:"email"`
	APIKey     string `gorm:"uniqueIndex;size:64" json:"-"`
	APIKeyHash string `gorm:"size:256;not null" json:"-"`
	Tier       string `gorm:"size:20;default:'free'" json:"tier"`
	RateLimit  int    `gorm:"default:100" json:"rate_limit"`
	IsActive   bool   `gorm:"default:true" json:"is_active"`
}

func (User) TableName() string {
	return "users"
}

type Transcription struct {
	BaseModel
	UserID          uuid.UUID  `gorm:"type:uuid;index;not null" json:"user_id"`
	User            User       `gorm:"foreignKey:UserID" json:"-"`
	Status          string     `gorm:"size:20;default:'pending';index" json:"status"`
	Provider        string     `gorm:"size:50;not null" json:"provider"`
	AudioURL        string     `gorm:"type:text" json:"audio_url,omitempty"`
	AudioDurationMs int        `json:"audio_duration_ms,omitempty"`
	Transcript      string     `gorm:"type:text" json:"transcript,omitempty"`
	Confidence      float64    `json:"confidence,omitempty"`
	Language        string     `gorm:"size:10" json:"language,omitempty"`
	LatencyMs       int        `json:"latency_ms,omitempty"`
	Metadata        string     `gorm:"type:jsonb" json:"metadata,omitempty"`
	ErrorMessage    string     `gorm:"type:text" json:"error_message,omitempty"`
	CompletedAt     *time.Time `json:"completed_at,omitempty"`
}

func (Transcription) TableName() string {
	return "transcriptions"
}

type Session struct {
	BaseModel
	UserID           uuid.UUID  `gorm:"type:uuid;index;not null" json:"user_id"`
	User             User       `gorm:"foreignKey:UserID" json:"-"`
	Status           string     `gorm:"size:20;default:'active';index" json:"status"`
	Provider         string     `gorm:"size:50;not null" json:"provider"`
	TotalAudioMs     int        `gorm:"default:0" json:"total_audio_ms"`
	TotalTranscripts int        `gorm:"default:0" json:"total_transcripts"`
	AvgLatencyMs     float64    `gorm:"default:0" json:"avg_latency_ms"`
	ClientIP         string     `gorm:"size:45" json:"client_ip,omitempty"`
	UserAgent        string     `gorm:"size:255" json:"user_agent,omitempty"`
	StartedAt        time.Time  `gorm:"default:CURRENT_TIMESTAMP" json:"started_at"`
	EndedAt          *time.Time `json:"ended_at,omitempty"`
}

func (Session) TableName() string {
	return "sessions"
}