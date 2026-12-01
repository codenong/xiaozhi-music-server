package index

import (
	"sort"
	"strings"
	"sync"

	"xiaozhi-music-server/internal/model"
)

type entry struct {
	song        *model.Song
	normTitle   string
	normArtist  string
	normVersion string
}

type MemIndex struct {
	mu       sync.RWMutex
	byID     map[string]*entry
	bySource map[string]*entry
	list     []*entry
}

func New() *MemIndex {
	return &MemIndex{
		byID:     make(map[string]*entry),
		bySource: make(map[string]*entry),
	}
}

func sourceKey(source, sourceID string) string {
	if source == "" || sourceID == "" {
		return ""
	}
	return strings.ToLower(strings.TrimSpace(source)) + ":" + strings.TrimSpace(sourceID)
}

func newEntry(s *model.Song) *entry {
	return &entry{
		song:        s,
		normTitle:   strings.ToLower(strings.TrimSpace(s.Title)),
		normArtist:  strings.ToLower(strings.TrimSpace(s.Artist)),
		normVersion: strings.ToLower(strings.TrimSpace(s.VersionTags)),
	}
}

func (m *MemIndex) Load(songs []*model.Song) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.byID = make(map[string]*entry, len(songs))
	m.bySource = make(map[string]*entry, len(songs))
	m.list = make([]*entry, 0, len(songs))

	for _, s := range songs {
		e := newEntry(s)
		m.byID[s.ID] = e
		if sk := sourceKey(s.Source, s.SourceID); sk != "" {
			m.bySource[sk] = e
		}
		m.list = append(m.list, e)
	}
}

func (m *MemIndex) Upsert(s *model.Song) {
	m.mu.Lock()
	defer m.mu.Unlock()

	e := newEntry(s)
	if old, ok := m.byID[s.ID]; ok {
		if sk := sourceKey(old.song.Source, old.song.SourceID); sk != "" {
			delete(m.bySource, sk)
		}
		for i, item := range m.list {
			if item.song.ID == s.ID {
				m.list[i] = e
				break
			}
		}
	} else {
		m.list = append(m.list, e)
	}

	m.byID[s.ID] = e
	if sk := sourceKey(s.Source, s.SourceID); sk != "" {
		m.bySource[sk] = e
	}
}

func (m *MemIndex) Remove(id string) {
	m.mu.Lock()
	defer m.mu.Unlock()

	old, ok := m.byID[id]
	if !ok {
		return
	}
	delete(m.byID, id)
	if sk := sourceKey(old.song.Source, old.song.SourceID); sk != "" {
		delete(m.bySource, sk)
	}
	for i, item := range m.list {
		if item.song.ID == id {
			m.list[i] = m.list[len(m.list)-1]
			m.list = m.list[:len(m.list)-1]
			break
		}
	}
}

func (m *MemIndex) Get(id string) (*model.Song, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	e, ok := m.byID[id]
	if !ok {
		return nil, false
	}
	return e.song, true
}

func (m *MemIndex) HasSource(source, sourceID string) bool {
	sk := sourceKey(source, sourceID)
	if sk == "" {
		return false
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	_, ok := m.bySource[sk]
	return ok
}

func (m *MemIndex) Count() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.byID)
}

type scored struct {
	song  *model.Song
	score int
}

func (m *MemIndex) Search(q, artist, version string, limit int) []*model.Song {
	if limit <= 0 {
		limit = 10
	}
	if limit > 100 {
		limit = 100
	}

	nq := strings.ToLower(strings.TrimSpace(q))
	na := strings.ToLower(strings.TrimSpace(artist))
	nv := strings.ToLower(strings.TrimSpace(version))

	m.mu.RLock()
	defer m.mu.RUnlock()

	matches := make([]scored, 0, limit*2)
	for _, e := range m.list {
		score := 0

		if nq != "" {
			switch {
			case e.normTitle == nq:
				score += 100
			case strings.HasPrefix(e.normTitle, nq):
				score += 60
			case strings.Contains(e.normTitle, nq):
				score += 30
			case strings.Contains(e.normArtist, nq):
				score += 15
			default:
				continue
			}
		}

		if na != "" {
			switch {
			case e.normArtist == na:
				score += 50
			case strings.Contains(e.normArtist, na):
				score += 25
			default:
				continue
			}
		}

		if nv != "" {
			if strings.Contains(e.normVersion, nv) {
				score += 20
			} else {
				continue
			}
		} else if strings.Contains(e.normVersion, "original") {
			score += 5
		}

		matches = append(matches, scored{song: e.song, score: score})
	}

	sort.Slice(matches, func(i, j int) bool {
		if matches[i].score != matches[j].score {
			return matches[i].score > matches[j].score
		}
		return matches[i].song.PlayCount > matches[j].song.PlayCount
	})

	if len(matches) > limit {
		matches = matches[:limit]
	}

	res := make([]*model.Song, len(matches))
	for i := range matches {
		res[i] = matches[i].song
	}
	return res
}
