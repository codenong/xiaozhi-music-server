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
	"xiaozhi-music-server/internal/model"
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
    status         TEXT NOT NULL DEFAULT 'pending',
    file_path      TEXT NOT NULL DEFAULT '',
    file_size      INTEGER NOT NULL DEFAULT 0,
    play_count     INTEGER NOT NULL DEFAULT 0,
    last_played_at DATETIME,
    created_at     DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_songs_source ON songs(source, source_id);
CREATE INDEX IF NOT EXISTS idx_songs_lru ON songs(status, COALESCE(last_played_at, created_at) ASC);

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
	log.SetFlags(log.LstdFlags | log.Lmicroseconds)

	cfg, err := config.Load()
	if err != nil {
		log.Fatalf("[boot] load config: %v", err)
	}
	if err := os.MkdirAll(cfg.DataDir, 0o755); err != nil {
		log.Fatalf("[boot] create data dir: %v", err)
	}

	log.Printf("[boot] config listen_addr=%s base_url=%s data_dir=%s max_disk_gb=%.2f download_workers=%d",
		cfg.ListenAddr, cfg.BaseURL, cfg.DataDir, cfg.MaxDiskGB, cfg.DownloadWorkers)

	schemaSource := "embedded"
	schemaSQL := defaultSchemaSQL
	if raw, err := os.ReadFile("schema.sql"); err == nil && len(raw) > 0 {
		schemaSQL = string(raw)
		schemaSource = "schema.sql"
	}
	log.Printf("[boot] initializing sqlite db=%s schema=%s", cfg.DBPath(), schemaSource)

	st, err := store.Open(cfg.DBPath(), schemaSQL)
	if err != nil {
		log.Fatalf("[boot] open sqlite store: %v", err)
	}
	defer st.Close()

	songs, _, err := st.LoadAllSongs(context.Background())
	if err != nil {
		log.Fatalf("[boot] load songs into hot index: %v", err)
	}

	validSongs := make([]*model.Song, 0, len(songs))
	var totalBytes int64
	for _, song := range songs {
		if ingest.IsSongFileValid(song) {
			validSongs = append(validSongs, song)
			totalBytes += song.FileSize
		} else {
			log.Printf("[boot] song file missing or size mismatch id=%s title=%q path=%s db_size=%d, resetting to pending",
				song.ID, song.Title, song.FilePath, song.FileSize)
			if resetErr := st.ResetSongPending(context.Background(), song.ID); resetErr != nil {
				log.Printf("[boot] reset pending failed id=%s: %v", song.ID, resetErr)
			}
		}
	}

	idx := index.New()
	idx.Load(validSongs)
	log.Printf("[boot] loaded %d songs (%.2f MB) into memory index", len(validSongs), float64(totalBytes)/(1024*1024))

	pb := metrics.NewPlayBuffer(st)
	defer pb.Close()

	ing, err := ingest.New(cfg, st, idx, totalBytes)
	if err != nil {
		log.Fatalf("[boot] init ingester: %v", err)
	}
	defer ing.Close()

	srv := &http.Server{
		Addr:              cfg.ListenAddr,
		Handler:           api.NewRouter(cfg, st, idx, ing, pb),
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       120 * time.Second,
	}

	go func() {
		log.Printf("[boot] xiaozhi-music-server listening on %s (base_url=%s)", cfg.ListenAddr, cfg.BaseURL)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("[http] server error: %v", err)
		}
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	sig := <-sigCh

	log.Printf("[shutdown] received signal=%s, draining connections...", sig)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		log.Printf("[shutdown] http shutdown: %v", err)
	}
	log.Println("[shutdown] completed")
}
