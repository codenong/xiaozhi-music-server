package ingest

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"

	"xiaozhi-music-server/internal/config"
	"xiaozhi-music-server/internal/index"
	"xiaozhi-music-server/internal/model"
	"xiaozhi-music-server/internal/store"
)

const (
	MinAudioBytes = 400 * 1024       // 400KB
	MaxUploadSize = 64 * 1024 * 1024 // 64MB
)

type UploadError struct {
	Status int
	Msg    string
}

func (e *UploadError) Error() string { return e.Msg }

type Ingester struct {
	cfg        *config.Config
	st         *store.Store
	idx        *index.MemIndex
	totalBytes atomic.Int64
}

func New(cfg *config.Config, st *store.Store, idx *index.MemIndex, initialBytes int64) (*Ingester, error) {
	if err := os.MkdirAll(cfg.TracksDir(), 0o755); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(cfg.TmpDir(), 0o755); err != nil {
		return nil, err
	}
	cleanTmpDir(cfg.TmpDir())

	ing := &Ingester{
		cfg: cfg,
		st:  st,
		idx: idx,
	}
	ing.totalBytes.Store(initialBytes)
	return ing, nil
}

func cleanTmpDir(tmpDir string) {
	entries, err := os.ReadDir(tmpDir)
	if err != nil {
		return
	}
	removed := 0
	for _, e := range entries {
		if !e.IsDir() && strings.HasSuffix(e.Name(), ".tmp") {
			if err := os.Remove(filepath.Join(tmpDir, e.Name())); err == nil {
				removed++
			}
		}
	}
	if removed > 0 {
		log.Printf("[ingest] cleaned %d orphaned tmp files from %s", removed, tmpDir)
	}
}

func (ing *Ingester) QueueLen() int {
	return 0
}

func (ing *Ingester) DiskUsedBytes() int64 {
	return ing.totalBytes.Load()
}

func (ing *Ingester) AdjustDiskBytes(delta int64) {
	ing.totalBytes.Add(delta)
}

func (ing *Ingester) Close() {}

func randomSuffix() string {
	var b [4]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

func shardTrackPath(tracksDir, id, ext string) string {
	if ext == "" {
		ext = ".mp3"
	}
	if len(id) >= 10 {
		return filepath.Join(tracksDir, id[8:10], id+ext)
	}
	return filepath.Join(tracksDir, id+ext)
}

func IsSongFileValid(song *model.Song) bool {
	if song == nil || song.Status != "ready" || song.FilePath == "" || song.FileSize <= MinAudioBytes {
		return false
	}
	stat, err := os.Stat(song.FilePath)
	if err != nil || !stat.Mode().IsRegular() {
		return false
	}
	return stat.Size() == song.FileSize
}

func (ing *Ingester) SaveUpload(ctx context.Context, id string, body io.Reader, expectedLen int64) (*model.Song, bool, error) {
	song, err := ing.st.GetSongByID(ctx, id)
	if err != nil {
		return nil, false, err
	}
	if song.Status == "ready" {
		if IsSongFileValid(song) {
			ing.idx.Upsert(song)
			return song, true, nil
		}
		log.Printf("[upload] ready song missing or size mismatch on disk id=%s path=%s db_size=%d, resetting to pending",
			id, song.FilePath, song.FileSize)
		ing.idx.Remove(id)
		if resetErr := ing.st.ResetSongPending(ctx, id); resetErr != nil {
			return nil, false, resetErr
		}
		song.Status = "pending"
		song.FilePath = ""
		song.FileSize = 0
	}

	tmpPath := filepath.Join(ing.cfg.TmpDir(), fmt.Sprintf("%s.%s.tmp", id, randomSuffix()))
	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return nil, false, err
	}

	written, copyErr := io.Copy(f, body)
	closeErr := f.Close()
	if copyErr != nil {
		_ = os.Remove(tmpPath)
		var maxErr *http.MaxBytesError
		if errors.As(copyErr, &maxErr) {
			return nil, false, &UploadError{Status: http.StatusRequestEntityTooLarge, Msg: "audio file exceeds max upload size"}
		}
		return nil, false, &UploadError{Status: http.StatusBadRequest, Msg: fmt.Sprintf("read upload body: %v", copyErr)}
	}
	if closeErr != nil {
		_ = os.Remove(tmpPath)
		return nil, false, closeErr
	}

	if expectedLen > 0 && written != expectedLen {
		_ = os.Remove(tmpPath)
		return nil, false, &UploadError{
			Status: http.StatusBadRequest,
			Msg:    fmt.Sprintf("incomplete upload: got %d bytes, expected %d", written, expectedLen),
		}
	}
	if written <= MinAudioBytes {
		_ = os.Remove(tmpPath)
		return nil, false, &UploadError{
			Status: http.StatusBadRequest,
			Msg:    fmt.Sprintf("file too small (%d bytes <= %d)", written, MinAudioBytes),
		}
	}

	ext, headerHex, valid := detectAudioFormat(tmpPath)
	log.Printf("[upload] verified id=%s written=%d expected=%d ext=%s header_hex=%s valid=%v",
		id, written, expectedLen, ext, headerHex, valid)
	if !valid {
		_ = os.Remove(tmpPath)
		return nil, false, &UploadError{
			Status: http.StatusBadRequest,
			Msg:    fmt.Sprintf("invalid audio file header (header_hex=%s)", headerHex),
		}
	}

	finalPath := shardTrackPath(ing.cfg.TracksDir(), id, ext)
	if err := os.MkdirAll(filepath.Dir(finalPath), 0o755); err != nil {
		_ = os.Remove(tmpPath)
		return nil, false, err
	}
	if err := os.Rename(tmpPath, finalPath); err != nil {
		_ = os.Remove(tmpPath)
		return nil, false, fmt.Errorf("atomic rename: %w", err)
	}

	won, err := ing.st.MarkSongReady(ctx, id, finalPath, written)
	if err != nil {
		_ = os.Remove(finalPath)
		return nil, false, err
	}
	if !won {
		// Another concurrent upload completed first; clean up our file and return existing ready song.
		log.Printf("[upload] race lost (already ready) id=%s, removing duplicate file %s", id, finalPath)
		_ = os.Remove(finalPath)
		existing, getErr := ing.st.GetSongByID(ctx, id)
		if getErr == nil {
			ing.idx.Upsert(existing)
			return existing, true, nil
		}
		return song, true, nil
	}

	song.Status = "ready"
	song.FilePath = finalPath
	song.FileSize = written
	ing.idx.Upsert(song)

	newTotal := ing.totalBytes.Add(written)
	log.Printf("[upload] saved id=%s title=%q ext=%s size=%d total_mb=%.2f",
		id, song.Title, ext, written, float64(newTotal)/(1024*1024))

	ing.evictIfNeeded(ctx, newTotal)
	return song, false, nil
}

func (ing *Ingester) evictIfNeeded(ctx context.Context, currentTotal int64) {
	maxBytes := ing.cfg.MaxDiskBytes()
	if maxBytes <= 0 || currentTotal <= maxBytes {
		return
	}
	targetBytes := int64(float64(maxBytes) * 0.90)
	toFree := currentTotal - targetBytes
	log.Printf("[lru] triggered used_bytes=%d max_bytes=%d target_free_bytes=%d", currentTotal, maxBytes, toFree)

	evicted, err := ing.st.EvictLRU(ctx, toFree)
	if err != nil {
		log.Printf("[lru] evict failed: %v", err)
		return
	}
	var freed int64
	for _, ev := range evicted {
		ing.idx.Remove(ev.ID)
		if rmErr := os.Remove(ev.FilePath); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
			log.Printf("[lru] remove %s: %v", ev.FilePath, rmErr)
		} else {
			log.Printf("[lru] evicted id=%s size=%d path=%s", ev.ID, ev.FileSize, ev.FilePath)
		}
		freed += ev.FileSize
	}
	ing.totalBytes.Add(-freed)
}

func detectAudioFormat(path string) (ext string, headerHex string, valid bool) {
	f, err := os.Open(path)
	if err != nil {
		return "", "", false
	}
	defer f.Close()

	var hdr [16]byte
	n, err := io.ReadFull(f, hdr[:])
	if err != nil && n < 4 {
		return "", fmt.Sprintf("%x", hdr[:n]), false
	}
	b := hdr[:n]
	hexStr := fmt.Sprintf("%x", b[:min(n, 12)])

	switch {
	case bytes.HasPrefix(b, []byte("ID3")):
		return ".mp3", hexStr, true
	case n >= 8 && string(b[4:8]) == "ftyp":
		return ".m4a", hexStr, true
	case bytes.HasPrefix(b, []byte("fLaC")):
		return ".flac", hexStr, true
	case bytes.HasPrefix(b, []byte("OggS")):
		return ".ogg", hexStr, true
	case n >= 12 && bytes.HasPrefix(b, []byte("RIFF")) && string(b[8:12]) == "WAVE":
		return ".wav", hexStr, true
	case n >= 12 && bytes.HasPrefix(b, []byte("FORM")) && (string(b[8:12]) == "AIFF" || string(b[8:12]) == "AIFC"):
		return ".aiff", hexStr, true
	case n >= 8 && bytes.Equal(b[:8], []byte{0x30, 0x26, 0xB2, 0x75, 0x8E, 0x66, 0xCF, 0x11}):
		return ".wma", hexStr, true
	case b[0] == 0xFF && (b[1]&0xF6) == 0xF0:
		// ADTS AAC frame sync
		return ".aac", hexStr, true
	case b[0] == 0xFF && (b[1]&0xE0) == 0xE0:
		// MPEG audio frame sync (MP3/MP2)
		return ".mp3", hexStr, true
	default:
		return "", hexStr, false
	}
}
