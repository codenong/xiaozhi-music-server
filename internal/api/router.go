package api

import (
	"database/sql"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"

	"xiaozhi-music-server/internal/config"
	"xiaozhi-music-server/internal/index"
	"xiaozhi-music-server/internal/ingest"
	"xiaozhi-music-server/internal/metrics"
	"xiaozhi-music-server/internal/model"
	"xiaozhi-music-server/internal/store"
)

type Server struct {
	cfg *config.Config
	st  *store.Store
	idx *index.MemIndex
	ing *ingest.Ingester
	pb  *metrics.PlayBuffer
}

func NewRouter(cfg *config.Config, st *store.Store, idx *index.MemIndex, ing *ingest.Ingester, pb *metrics.PlayBuffer) http.Handler {
	s := &Server{cfg: cfg, st: st, idx: idx, ing: ing, pb: pb}
	mux := http.NewServeMux()

	mux.HandleFunc("GET /api/songs", s.handleSearchSongs)
	mux.HandleFunc("POST /api/ingest", s.handleIngest)
	mux.HandleFunc("DELETE /api/songs/{id}", s.handleDeleteSong)
	mux.HandleFunc("GET /audio/{file}", s.handleStreamAudio)
	mux.HandleFunc("POST /api/playlists", s.handleCreatePlaylist)
	mux.HandleFunc("GET /api/playlists/{pid}/next", s.handleNextPlaylistSong)
	mux.HandleFunc("GET /health", s.handleHealth)

	return mux
}

func (s *Server) toSongResponse(song *model.Song) model.SongResponse {
	return model.SongResponse{
		ID:          song.ID,
		Title:       song.Title,
		Artist:      song.Artist,
		Album:       song.Album,
		Duration:    song.Duration,
		VersionTags: song.VersionTags,
		PlayURL:     s.cfg.BaseURL + "/audio/" + song.ID + ".mp3",
	}
}

func (s *Server) handleSearchSongs(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query().Get("q")
	artist := r.URL.Query().Get("artist")
	version := r.URL.Query().Get("version")
	limit := 10
	if rawLimit := r.URL.Query().Get("limit"); rawLimit != "" {
		if n, err := strconv.Atoi(rawLimit); err == nil && n > 0 {
			limit = n
		}
	}

	songs := s.idx.Search(q, artist, version, limit)
	resp := make([]model.SongResponse, 0, len(songs))
	for _, song := range songs {
		resp = append(resp, s.toSongResponse(song))
	}
	writeJSON(w, http.StatusOK, map[string]any{"songs": resp})
}

func (s *Server) handleIngest(w http.ResponseWriter, r *http.Request) {
	var req model.IngestRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid json payload")
		return
	}
	if strings.TrimSpace(req.Title) == "" || strings.TrimSpace(req.URL) == "" {
		writeError(w, http.StatusBadRequest, "title and url are required")
		return
	}

	if err := s.ing.Enqueue(req); err != nil {
		if errors.Is(err, ingest.ErrQueueFull) {
			w.Header().Set("Retry-After", "5")
			writeError(w, http.StatusTooManyRequests, "ingest queue is full")
			return
		}
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	writeJSON(w, http.StatusAccepted, map[string]string{"status": "accepted"})
}

func (s *Server) handleDeleteSong(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if id == "" {
		writeError(w, http.StatusBadRequest, "missing song id")
		return
	}

	filePath, fileSize, err := s.st.DeleteSong(r.Context(), id)
	if errors.Is(err, sql.ErrNoRows) {
		writeError(w, http.StatusNotFound, "song not found")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	s.idx.Remove(id)
	if err := os.Remove(filePath); err != nil && !errors.Is(err, os.ErrNotExist) {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	s.ing.AdjustDiskBytes(-fileSize)

	writeJSON(w, http.StatusOK, map[string]string{"status": "deleted", "id": id})
}

func (s *Server) handleStreamAudio(w http.ResponseWriter, r *http.Request) {
	file := r.PathValue("file")
	if !strings.HasSuffix(file, ".mp3") {
		http.NotFound(w, r)
		return
	}
	id := strings.TrimSuffix(file, ".mp3")

	song, ok := s.idx.Get(id)
	if !ok {
		http.NotFound(w, r)
		return
	}

	f, err := os.Open(song.FilePath)
	if err != nil {
		http.NotFound(w, r)
		return
	}
	defer f.Close()

	stat, err := f.Stat()
	if err != nil {
		http.NotFound(w, r)
		return
	}

	w.Header().Set("Content-Type", "audio/mpeg")
	w.Header().Set("Accept-Ranges", "bytes")
	w.Header().Set("Cache-Control", "public, max-age=31536000, immutable")

	clientIP := clientAddr(r)
	s.pb.Record(id, clientIP, r.Header.Get("Range"))

	// http.ServeContent handles 206 Partial Content and delegates to sendfile(2) on Linux.
	http.ServeContent(w, r, file, stat.ModTime(), f)
}

func (s *Server) handleCreatePlaylist(w http.ResponseWriter, r *http.Request) {
	var req model.PlaylistCreateRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid json payload")
		return
	}
	if len(req.SongIDs) == 0 {
		writeError(w, http.StatusBadRequest, "song_ids is required")
		return
	}

	pid := model.NewID()
	if err := s.st.CreatePlaylist(r.Context(), pid, req.SongIDs); err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	writeJSON(w, http.StatusCreated, model.PlaylistCreateResponse{
		PlaylistID: pid,
		Count:      len(req.SongIDs),
	})
}

func (s *Server) handleNextPlaylistSong(w http.ResponseWriter, r *http.Request) {
	pid := r.PathValue("pid")
	if pid == "" {
		writeError(w, http.StatusBadRequest, "missing playlist id")
		return
	}

	song, done, err := s.st.NextPlaylistSong(r.Context(), pid)
	if errors.Is(err, sql.ErrNoRows) {
		writeError(w, http.StatusNotFound, "playlist not found")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if done {
		writeJSON(w, http.StatusOK, model.PlaylistNextResponse{Done: true})
		return
	}

	resp := s.toSongResponse(song)
	writeJSON(w, http.StatusOK, model.PlaylistNextResponse{
		Done: false,
		Song: &resp,
	})
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, model.HealthResponse{
		Status:        "ok",
		TotalSongs:    s.idx.Count(),
		DiskUsedBytes: s.ing.DiskUsedBytes(),
		MaxDiskBytes:  s.cfg.MaxDiskBytes(),
		QueueLength:   s.ing.QueueLen(),
	})
}

func clientAddr(r *http.Request) string {
	if xff := r.Header.Get("X-Forwarded-For"); xff != "" {
		parts := strings.Split(xff, ",")
		return strings.TrimSpace(parts[0])
	}
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}
