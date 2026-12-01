package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"xiaozhi-music-server/internal/api"
	"xiaozhi-music-server/internal/config"
	"xiaozhi-music-server/internal/index"
	"xiaozhi-music-server/internal/ingest"
	"xiaozhi-music-server/internal/metrics"
	"xiaozhi-music-server/internal/store"
)

const defaultSchemaSQL = `
PRAGMA journal_mode = WAL;
PRAGMA synchronous = NORMAL;
PRAGMA foreign_keys = ON;

CREATE TABLE IF NOT EXISTS songs (
    id             TEXT PRIMARY KEY,
    title          TEXT NOT NULL,
    artist         TEXT NOT NULL,
    album          TEXT NOT NULL DEFAULT '',
    duration       INTEGER NOT NULL DEFAULT 0,
    version_tags   TEXT NOT NULL DEFAULT 'original',
    source         TEXT NOT NULL,
    source_id      TEXT NOT NULL,
    file_path      TEXT NOT NULL,
    file_size      INTEGER NOT NULL,
    play_count     INTEGER NOT NULL DEFAULT 0,
    last_played_at DATETIME,
    created_at     DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_songs_source ON songs(source, source_id);
CREATE INDEX IF NOT EXISTS idx_songs_lru ON songs(COALESCE(last_played_at, created_at) ASC);

CREATE TABLE IF NOT EXISTS playlists (
    id          TEXT PRIMARY KEY,
    current_idx INTEGER NOT NULL DEFAULT 0,
    created_at  DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS playlist_items (
    playlist_id TEXT NOT NULL REFERENCES playlists(id) ON DELETE CASCADE,
    position    INTEGER NOT NULL,
    song_id     TEXT NOT NULL REFERENCES songs(id) ON DELETE CASCADE,
    PRIMARY KEY (playlist_id, position)
);
`

func main() {
	cfg, err := config.Load()
	if err != nil {
		log.Fatalf("load config: %v", err)
	}
	if err := os.MkdirAll(cfg.DataDir, 0o755); err != nil {
		log.Fatalf("create data dir: %v", err)
	}

	schemaSQL := defaultSchemaSQL
	if raw, err := os.ReadFile("schema.sql"); err == nil && len(raw) > 0 {
		schemaSQL = string(raw)
	}

	st, err := store.Open(cfg.DBPath(), schemaSQL)
	if err != nil {
		log.Fatalf("open sqlite store: %v", err)
	}
	defer st.Close()

	songs, totalBytes, err := st.LoadAllSongs(context.Background())
	if err != nil {
		log.Fatalf("load songs into hot index: %v", err)
	}

	idx := index.New()
	idx.Load(songs)
	log.Printf("loaded %d songs (%.2f MB) into memory index", len(songs), float64(totalBytes)/(1024*1024))

	pb := metrics.NewPlayBuffer(st)
	defer pb.Close()

	ing, err := ingest.New(cfg, st, idx, totalBytes)
	if err != nil {
		log.Fatalf("init ingester: %v", err)
	}
	defer ing.Close()

	srv := &http.Server{
		Addr:              cfg.ListenAddr,
		Handler:           api.NewRouter(cfg, st, idx, ing, pb),
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       120 * time.Second,
	}

	go func() {
		log.Printf("xiaozhi-music-server listening on %s (base_url=%s)", cfg.ListenAddr, cfg.BaseURL)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("http server error: %v", err)
		}
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh

	log.Println("shutting down gracefully...")
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		log.Printf("http shutdown: %v", err)
	}
}
