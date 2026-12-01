package ingest

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sync/singleflight"

	"xiaozhi-music-server/internal/config"
	"xiaozhi-music-server/internal/index"
	"xiaozhi-music-server/internal/model"
	"xiaozhi-music-server/internal/store"
)

const minMP3Bytes = 400 * 1024 // 400KB

var ErrQueueFull = errors.New("ingest queue is full")

type Ingester struct {
	cfg        *config.Config
	st         *store.Store
	idx        *index.MemIndex
	client     *http.Client
	sf         singleflight.Group
	queue      chan model.IngestRequest
	inFlight   sync.Map
	totalBytes atomic.Int64
	wg         sync.WaitGroup
	stopOnce   sync.Once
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
		client: &http.Client{
			Timeout: 90 * time.Second,
		},
		queue: make(chan model.IngestRequest, 512),
	}
	ing.totalBytes.Store(initialBytes)

	for i := 0; i < cfg.DownloadWorkers; i++ {
		ing.wg.Add(1)
		go ing.worker(i + 1)
	}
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

func shardTrackPath(tracksDir, id string) string {
	// id = 8-char hex timestamp + 16-char hex random; use random byte [8:10] for 256-way sharding.
	if len(id) >= 10 {
		return filepath.Join(tracksDir, id[8:10], id+".mp3")
	}
	return filepath.Join(tracksDir, id+".mp3")
}

func dedupKey(req model.IngestRequest) string {
	if req.Source != "" && req.SourceID != "" {
		return strings.ToLower(strings.TrimSpace(req.Source)) + ":" + strings.TrimSpace(req.SourceID)
	}
	return strings.ToLower(strings.TrimSpace(req.Title)) + "|" + strings.ToLower(strings.TrimSpace(req.Artist))
}

func (ing *Ingester) Enqueue(req model.IngestRequest) error {
	key := dedupKey(req)
	if req.Source != "" && req.SourceID != "" && ing.idx.HasSource(req.Source, req.SourceID) {
		log.Printf("[ingest] skip already_indexed key=%s title=%q", key, req.Title)
		return nil
	}
	if _, loaded := ing.inFlight.LoadOrStore(key, struct{}{}); loaded {
		log.Printf("[ingest] skip already_inflight key=%s title=%q", key, req.Title)
		return nil
	}

	select {
	case ing.queue <- req:
		log.Printf("[ingest] enqueued key=%s title=%q artist=%q queue_len=%d", key, req.Title, req.Artist, len(ing.queue))
		return nil
	default:
		ing.inFlight.Delete(key)
		return ErrQueueFull
	}
}

func (ing *Ingester) QueueLen() int {
	return len(ing.queue)
}

func (ing *Ingester) DiskUsedBytes() int64 {
	return ing.totalBytes.Load()
}

func (ing *Ingester) AdjustDiskBytes(delta int64) {
	ing.totalBytes.Add(delta)
}

func (ing *Ingester) worker(workerID int) {
	defer ing.wg.Done()
	for req := range ing.queue {
		key := dedupKey(req)
		_, err, shared := ing.sf.Do(key, func() (any, error) {
			return nil, ing.process(workerID, req)
		})
		ing.inFlight.Delete(key)
		if err != nil {
			log.Printf("[ingest] worker=%d failed key=%s title=%q shared=%v err=%v", workerID, key, req.Title, shared, err)
		}
	}
}

func (ing *Ingester) process(workerID int, req model.IngestRequest) error {
	start := time.Now()
	key := dedupKey(req)
	ctx, cancel := context.WithTimeout(context.Background(), 95*time.Second)
	defer cancel()

	if req.Source != "" && req.SourceID != "" {
		exists, err := ing.st.ExistsBySource(ctx, req.Source, req.SourceID)
		if err != nil {
			return err
		}
		if exists {
			log.Printf("[ingest] worker=%d skip db_exists key=%s", workerID, key)
			return nil
		}
	}

	id := model.NewID()
	tmpPath := filepath.Join(ing.cfg.TmpDir(), id+".mp3.tmp")
	finalPath := shardTrackPath(ing.cfg.TracksDir(), id)

	log.Printf("[ingest] worker=%d downloading key=%s id=%s url=%s", workerID, key, id, req.URL)
	size, err := ing.downloadAndVerify(ctx, req.URL, tmpPath)
	if err != nil {
		_ = os.Remove(tmpPath)
		return err
	}

	if err := os.MkdirAll(filepath.Dir(finalPath), 0o755); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("create shard dir: %w", err)
	}

	if err := os.Rename(tmpPath, finalPath); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("atomic rename: %w", err)
	}

	versionTags := strings.TrimSpace(req.VersionTags)
	if versionTags == "" {
		versionTags = "original"
	}

	song := &model.Song{
		ID:          id,
		Title:       strings.TrimSpace(req.Title),
		Artist:      strings.TrimSpace(req.Artist),
		Album:       strings.TrimSpace(req.Album),
		Duration:    req.Duration,
		VersionTags: versionTags,
		Source:      strings.TrimSpace(req.Source),
		SourceID:    strings.TrimSpace(req.SourceID),
		FilePath:    finalPath,
		FileSize:    size,
		CreatedAt:   time.Now().UTC(),
	}

	if err := ing.st.InsertSong(ctx, song); err != nil {
		_ = os.Remove(finalPath)
		return fmt.Errorf("insert song: %w", err)
	}

	ing.idx.Upsert(song)
	newTotal := ing.totalBytes.Add(size)
	log.Printf("[ingest] worker=%d saved id=%s key=%s title=%q size=%d elapsed=%s total_mb=%.2f",
		workerID, id, key, song.Title, size, time.Since(start), float64(newTotal)/(1024*1024))

	maxBytes := ing.cfg.MaxDiskBytes()
	if maxBytes > 0 && newTotal > maxBytes {
		targetBytes := int64(float64(maxBytes) * 0.90)
		toFree := newTotal - targetBytes
		log.Printf("[lru] triggered used_bytes=%d max_bytes=%d target_free_bytes=%d", newTotal, maxBytes, toFree)
		evicted, err := ing.st.EvictLRU(ctx, toFree)
		if err != nil {
			log.Printf("[lru] evict failed: %v", err)
		} else {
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
	}
	return nil
}

func (ing *Ingester) downloadAndVerify(ctx context.Context, rawURL, tmpPath string) (int64, error) {
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return 0, err
	}
	httpReq.Header.Set("User-Agent", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36")
	httpReq.Header.Set("Accept", "*/*")
	httpReq.Header.Set("Accept-Language", "zh-CN,zh;q=0.9,en;q=0.8")
	if httpReq.URL != nil && httpReq.URL.Scheme != "" && httpReq.URL.Host != "" {
		httpReq.Header.Set("Referer", httpReq.URL.Scheme+"://"+httpReq.URL.Host+"/")
	}
	resp, err := ing.client.Do(httpReq)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()

	ct := resp.Header.Get("Content-Type")
	if resp.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("unexpected status %d content_type=%q", resp.StatusCode, ct)
	}

	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return 0, err
	}

	written, copyErr := io.Copy(f, resp.Body)
	closeErr := f.Close()
	if copyErr != nil {
		return 0, copyErr
	}
	if closeErr != nil {
		return 0, closeErr
	}

	headerHex, validMP3 := inspectMP3Header(tmpPath)
	log.Printf("[ingest] http_result status=%d content_type=%q content_length=%d written=%d header_hex=%s valid_mp3=%v",
		resp.StatusCode, ct, resp.ContentLength, written, headerHex, validMP3)

	if resp.ContentLength > 0 && written != resp.ContentLength {
		return 0, fmt.Errorf("incomplete download: got %d, expected %d", written, resp.ContentLength)
	}
	if written <= minMP3Bytes {
		return 0, fmt.Errorf("file too small (%d bytes <= %d)", written, minMP3Bytes)
	}
	if !validMP3 {
		return 0, fmt.Errorf("invalid MP3 header magic bytes (header_hex=%s)", headerHex)
	}
	return written, nil
}

func inspectMP3Header(path string) (string, bool) {
	f, err := os.Open(path)
	if err != nil {
		return "", false
	}
	defer f.Close()

	var hdr [12]byte
	n, err := io.ReadFull(f, hdr[:])
	if err != nil && n < 3 {
		return fmt.Sprintf("%x", hdr[:n]), false
	}
	hexStr := fmt.Sprintf("%x", hdr[:n])
	// ID3v2 tag ("ID3") or MPEG audio frame sync (11 bits set: 0xFF 0xE0)
	valid := (hdr[0] == 'I' && hdr[1] == 'D' && hdr[2] == '3') || (hdr[0] == 0xFF && (hdr[1]&0xE0) == 0xE0)
	return hexStr, valid
}

func (ing *Ingester) Close() {
	ing.stopOnce.Do(func() {
		close(ing.queue)
		ing.wg.Wait()
	})
}
