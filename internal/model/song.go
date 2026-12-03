package model

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"time"
)

type Song struct {
	ID           string     `json:"id"`
	Title        string     `json:"title"`
	Artist       string     `json:"artist"`
	Album        string     `json:"album"`
	Duration     int        `json:"duration"`
	VersionTags  string     `json:"version_tags"`
	Source       string     `json:"source"`
	SourceID     string     `json:"source_id"`
	Status       string     `json:"status"`
	FilePath     string     `json:"-"`
	FileSize     int64      `json:"file_size"`
	PlayCount    int64      `json:"play_count"`
	LastPlayedAt *time.Time `json:"last_played_at,omitempty"`
	CreatedAt    time.Time  `json:"created_at"`
}

type SongResponse struct {
	ID          string `json:"id"`
	Title       string `json:"title"`
	Artist      string `json:"artist"`
	Album       string `json:"album"`
	Duration    int    `json:"duration"`
	VersionTags string `json:"version_tags"`
	PlayURL     string `json:"play_url"`
}

type IngestRequest struct {
	Title       string `json:"title"`
	Artist      string `json:"artist"`
	Album       string `json:"album"`
	Duration    int    `json:"duration"`
	VersionTags string `json:"version_tags"`
	Source      string `json:"source"`
	SourceID    string `json:"source_id"`
}

type IngestResponse struct {
	SongID     string `json:"song_id"`
	NeedUpload bool   `json:"need_upload"`
	UploadURL  string `json:"upload_url"`
	PlayURL    string `json:"play_url"`
}

type PlaylistCreateRequest struct {
	SongIDs []string `json:"song_ids"`
}

type PlaylistCreateResponse struct {
	PlaylistID string `json:"playlist_id"`
	Count      int    `json:"count"`
}

type PlaylistNextResponse struct {
	Done bool          `json:"done"`
	Song *SongResponse `json:"song,omitempty"`
}

type HealthResponse struct {
	Status        string `json:"status"`
	TotalSongs    int    `json:"total_songs"`
	DiskUsedBytes int64  `json:"disk_used_bytes"`
	MaxDiskBytes  int64  `json:"max_disk_bytes"`
	QueueLength   int    `json:"queue_length"`
}

// NewID generates a sortable 24-char hex ID (timestamp + random).
func NewID() string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return fmt.Sprintf("%08x%s", time.Now().Unix(), hex.EncodeToString(b[:]))
}
