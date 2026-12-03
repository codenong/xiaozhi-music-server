package api

import (
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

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

type statusWriter struct {
	http.ResponseWriter
	status int
	bytes  int64
}

func (w *statusWriter) WriteHeader(code int) {
	w.status = code
	w.ResponseWriter.WriteHeader(code)
}

func (w *statusWriter) Write(b []byte) (int, error) {
	if w.status == 0 {
		w.status = http.StatusOK
	}
	n, err := w.ResponseWriter.Write(b)
	w.bytes += int64(n)
	return n, err
}

// ReadFrom preserves Linux sendfile(2) zero-copy while counting streamed bytes.
func (w *statusWriter) ReadFrom(r io.Reader) (int64, error) {
	if w.status == 0 {
		w.status = http.StatusOK
	}
	if rf, ok := w.ResponseWriter.(io.ReaderFrom); ok {
		n, err := rf.ReadFrom(r)
		w.bytes += n
		return n, err
	}
	n, err := io.Copy(w.ResponseWriter, r)
	w.bytes += n
	return n, err
}

func (w *statusWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

func loggingMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		sw := &statusWriter{ResponseWriter: w}
		next.ServeHTTP(sw, r)
		if sw.status == 0 {
			sw.status = http.StatusOK
		}
		rng := r.Header.Get("Range")
		if rng != "" {
			log.Printf("[http] %s %s -> %d (%d bytes, %s) ip=%s range=%q",
				r.Method, r.URL.RequestURI(), sw.status, sw.bytes, time.Since(start), clientAddr(r), rng)
		} else {
			log.Printf("[http] %s %s -> %d (%d bytes, %s) ip=%s",
				r.Method, r.URL.RequestURI(), sw.status, sw.bytes, time.Since(start), clientAddr(r))
		}
	})
}

func NewRouter(cfg *config.Config, st *store.Store, idx *index.MemIndex, ing *ingest.Ingester, pb *metrics.PlayBuffer) http.Handler {
	s := &Server{cfg: cfg, st: st, idx: idx, ing: ing, pb: pb}
	mux := http.NewServeMux()

	mux.HandleFunc("GET /api/songs", s.handleSearchSongs)
	mux.HandleFunc("POST /api/ingest", s.handleIngest)
	mux.HandleFunc("POST /api/songs/{id}/upload", s.handleUploadSong)
	mux.HandleFunc("DELETE /api/songs/{id}", s.handleDeleteSong)
	mux.HandleFunc("GET /audio/{file}", s.handleStreamAudio)
	mux.HandleFunc("POST /api/playlists", s.handleCreatePlaylist)
	mux.HandleFunc("GET /api/playlists/{pid}/next", s.handleNextPlaylistSong)
	mux.HandleFunc("GET /health", s.handleHealth)

	return loggingMiddleware(mux)
}

func songExt(song *model.Song) string {
	ext := strings.ToLower(filepath.Ext(song.FilePath))
	if ext == "" {
		return ".mp3"
	}
	return ext
}

func mimeForExt(ext string) string {
	switch strings.ToLower(ext) {
	case ".m4a", ".mp4":
		return "audio/mp4"
	case ".flac":
		return "audio/flac"
	case ".ogg":
		return "audio/ogg"
	case ".wav":
		return "audio/wav"
	case ".aac":
		return "audio/aac"
	case ".wma":
		return "audio/x-ms-wma"
	case ".aiff":
		return "audio/aiff"
	default:
		return "audio/mpeg"
	}
}

func (s *Server) playURL(song *model.Song) string {
	return s.cfg.BaseURL + "/audio/" + song.ID + songExt(song)
}

func (s *Server) toSongResponse(song *model.Song) model.SongResponse {
	return model.SongResponse{
		ID:          song.ID,
		Title:       song.Title,
		Artist:      song.Artist,
		Album:       song.Album,
		Duration:    song.Duration,
		VersionTags: song.VersionTags,
		PlayURL:     s.playURL(song),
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
	log.Printf("[search] q=%q artist=%q version=%q limit=%d hits=%d", q, artist, version, limit, len(resp))
	writeJSON(w, http.StatusOK, map[string]any{"songs": resp})
}

func (s *Server) handleIngest(w http.ResponseWriter, r *http.Request) {
	var req model.IngestRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&req); err != nil {
		log.Printf("[api] ingest invalid json: %v", err)
		writeError(w, http.StatusBadRequest, "invalid json payload")
		return
	}

	title := strings.TrimSpace(req.Title)
	source := strings.ToLower(strings.TrimSpace(req.Source))
	sourceID := strings.TrimSpace(req.SourceID)
	if title == "" || source == "" || sourceID == "" {
		log.Printf("[api] ingest missing required fields title=%q source=%q source_id=%q", title, source, sourceID)
		writeError(w, http.StatusBadRequest, "title, source and source_id are required")
		return
	}

	versionTags := strings.TrimSpace(req.VersionTags)
	if versionTags == "" {
		versionTags = "original"
	}

	song, err := s.st.PrepareOrGetSong(r.Context(), &model.Song{
		ID:          model.NewID(),
		Title:       title,
		Artist:      strings.TrimSpace(req.Artist),
		Album:       strings.TrimSpace(req.Album),
		Duration:    req.Duration,
		VersionTags: versionTags,
		Source:      source,
		SourceID:    sourceID,
		Status:      "pending",
		CreatedAt:   time.Now().UTC(),
	})
	if err != nil {
		log.Printf("[api] ingest db error key=%s:%s: %v", source, sourceID, err)
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	if song.Status == "ready" {
		if ingest.IsSongFileValid(song) {
			s.idx.Upsert(song)
			playURL := s.playURL(song)
			log.Printf("[ingest] prepared key=%s:%s song_id=%s status=ready need_upload=false", source, sourceID, song.ID)
			writeJSON(w, http.StatusOK, model.IngestResponse{
				SongID:     song.ID,
				NeedUpload: false,
				UploadURL:  "",
				PlayURL:    playURL,
			})
			return
		}
		log.Printf("[ingest] ready song missing or size mismatch key=%s:%s song_id=%s path=%s db_size=%d, resetting to pending",
			source, sourceID, song.ID, song.FilePath, song.FileSize)
		s.idx.Remove(song.ID)
		if resetErr := s.st.ResetSongPending(r.Context(), song.ID); resetErr != nil {
			log.Printf("[ingest] reset pending failed song_id=%s: %v", song.ID, resetErr)
			writeError(w, http.StatusInternalServerError, resetErr.Error())
			return
		}
	}

	uploadURL := s.cfg.BaseURL + "/api/songs/" + song.ID + "/upload"
	log.Printf("[ingest] prepared key=%s:%s song_id=%s status=pending need_upload=true", source, sourceID, song.ID)
	writeJSON(w, http.StatusOK, model.IngestResponse{
		SongID:     song.ID,
		NeedUpload: true,
		UploadURL:  uploadURL,
		PlayURL:    "",
	})
}

func (s *Server) handleUploadSong(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if id == "" {
		writeError(w, http.StatusBadRequest, "missing song id")
		return
	}

	log.Printf("[upload] start id=%s ip=%s content_type=%q content_length=%d",
		id, clientAddr(r), r.Header.Get("Content-Type"), r.ContentLength)

	limitedBody := http.MaxBytesReader(w, r.Body, ingest.MaxUploadSize)
	song, idempotent, err := s.ing.SaveUpload(r.Context(), id, limitedBody, r.ContentLength)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			log.Printf("[upload] song not found id=%s", id)
			writeError(w, http.StatusNotFound, "song not found")
			return
		}
		var upErr *ingest.UploadError
		if errors.As(err, &upErr) {
			log.Printf("[upload] rejected id=%s status=%d err=%s", id, upErr.Status, upErr.Msg)
			writeError(w, upErr.Status, upErr.Msg)
			return
		}
		log.Printf("[upload] failed id=%s: %v", id, err)
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	playURL := s.playURL(song)
	if idempotent {
		log.Printf("[upload] idempotent ready id=%s play_url=%s", id, playURL)
	} else {
		log.Printf("[upload] completed id=%s title=%q size=%d play_url=%s", id, song.Title, song.FileSize, playURL)
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"status":   "ready",
		"song_id":  song.ID,
		"play_url": playURL,
	})
}

func (s *Server) handleDeleteSong(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if id == "" {
		writeError(w, http.StatusBadRequest, "missing song id")
		return
	}

	filePath, fileSize, err := s.st.DeleteSong(r.Context(), id)
	if errors.Is(err, sql.ErrNoRows) {
		log.Printf("[api] delete not found id=%s", id)
		writeError(w, http.StatusNotFound, "song not found")
		return
	}
	if err != nil {
		log.Printf("[api] delete failed id=%s: %v", id, err)
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	s.idx.Remove(id)
	if filePath != "" {
		if err := os.Remove(filePath); err != nil && !errors.Is(err, os.ErrNotExist) {
			log.Printf("[api] remove file failed path=%s: %v", filePath, err)
			writeError(w, http.StatusInternalServerError, err.Error())
			return
		}
	}
	s.ing.AdjustDiskBytes(-fileSize)
	log.Printf("[api] deleted song id=%s size=%d path=%s", id, fileSize, filePath)

	writeJSON(w, http.StatusOK, map[string]string{"status": "deleted", "id": id})
}

func (s *Server) handleStreamAudio(w http.ResponseWriter, r *http.Request) {
	file := r.PathValue("file")
	ext := filepath.Ext(file)
	if ext == "" {
		http.NotFound(w, r)
		return
	}
	id := strings.TrimSuffix(file, ext)

	song, ok := s.idx.Get(id)
	if !ok {
		log.Printf("[audio] song not in index id=%s", id)
		http.NotFound(w, r)
		return
	}

	f, err := os.Open(song.FilePath)
	if err != nil {
		log.Printf("[audio] open file failed id=%s path=%s: %v", id, song.FilePath, err)
		http.NotFound(w, r)
		return
	}
	defer f.Close()

	stat, err := f.Stat()
	if err != nil {
		http.NotFound(w, r)
		return
	}
	if song.FileSize > 0 && stat.Size() != song.FileSize {
		log.Printf("[audio] size mismatch id=%s disk=%d db=%d, resetting to pending", id, stat.Size(), song.FileSize)
		s.idx.Remove(id)
		_ = s.st.ResetSongPending(r.Context(), id)
		http.NotFound(w, r)
		return
	}

	w.Header().Set("Content-Type", mimeForExt(filepath.Ext(song.FilePath)))
	w.Header().Set("Accept-Ranges", "bytes")
	w.Header().Set("Cache-Control", "public, max-age=31536000, immutable")

	clientIP := clientAddr(r)
	rng := r.Header.Get("Range")
	log.Printf("[audio] stream start id=%s title=%q size=%d ip=%s range=%q ua=%q",
		id, song.Title, stat.Size(), clientIP, rng, r.UserAgent())
	s.pb.Record(id, clientIP, rng)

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
		log.Printf("[playlist] create failed: %v", err)
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	log.Printf("[playlist] created pid=%s count=%d", pid, len(req.SongIDs))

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
		log.Printf("[playlist] next failed pid=%s: %v", pid, err)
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
