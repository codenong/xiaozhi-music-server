package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	_ "modernc.org/sqlite"

	"xiaozhi-music-server/internal/model"
)

type PlayStatUpdate struct {
	Delta        int64
	LastPlayedAt time.Time
}

type EvictedSong struct {
	ID       string
	FilePath string
	FileSize int64
}

type Store struct {
	readDB  *sql.DB
	writeDB *sql.DB
}

func Open(dbPath string, schemaSQL string) (*Store, error) {
	writeDSN := fmt.Sprintf("file:%s?_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)&_pragma=foreign_keys(ON)&_pragma=busy_timeout(5000)", dbPath)
	writeDB, err := sql.Open("sqlite", writeDSN)
	if err != nil {
		return nil, fmt.Errorf("open writeDB: %w", err)
	}
	writeDB.SetMaxOpenConns(1)
	writeDB.SetMaxIdleConns(1)

	if err := migrateSongsStatus(writeDB); err != nil {
		_ = writeDB.Close()
		return nil, fmt.Errorf("migrate schema: %w", err)
	}

	if _, err := writeDB.Exec(schemaSQL); err != nil {
		_ = writeDB.Close()
		return nil, fmt.Errorf("init schema: %w", err)
	}

	readDSN := fmt.Sprintf("file:%s?mode=ro&_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)", dbPath)
	readDB, err := sql.Open("sqlite", readDSN)
	if err != nil {
		_ = writeDB.Close()
		return nil, fmt.Errorf("open readDB: %w", err)
	}
	readDB.SetMaxOpenConns(32)
	readDB.SetMaxIdleConns(8)

	return &Store{readDB: readDB, writeDB: writeDB}, nil
}

// migrateSongsStatus adds status='ready' to existing songs tables created before status was introduced.
func migrateSongsStatus(db *sql.DB) error {
	var tableExists int
	if err := db.QueryRow(`SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='songs'`).Scan(&tableExists); err != nil {
		return err
	}
	if tableExists == 0 {
		return nil
	}

	rows, err := db.Query(`PRAGMA table_info(songs)`)
	if err != nil {
		return err
	}
	defer rows.Close()

	hasStatus := false
	for rows.Next() {
		var cid int
		var name, ctype string
		var notnull int
		var dflt sql.NullString
		var pk int
		if err := rows.Scan(&cid, &name, &ctype, &notnull, &dflt, &pk); err != nil {
			return err
		}
		if name == "status" {
			hasStatus = true
			break
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if !hasStatus {
		if _, err := db.Exec(`ALTER TABLE songs ADD COLUMN status TEXT NOT NULL DEFAULT 'ready'`); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) Close() error {
	var err1, err2 error
	if s.readDB != nil {
		err1 = s.readDB.Close()
	}
	if s.writeDB != nil {
		err2 = s.writeDB.Close()
	}
	return errors.Join(err1, err2)
}

func (s *Store) LoadAllSongs(ctx context.Context) ([]*model.Song, int64, error) {
	rows, err := s.readDB.QueryContext(ctx, `
		SELECT id, title, artist, album, duration, version_tags, source, source_id,
		       status, file_path, file_size, play_count, last_played_at, created_at
		FROM songs
		WHERE status = 'ready'
	`)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()

	var songs []*model.Song
	var totalBytes int64
	for rows.Next() {
		var song model.Song
		var lastPlayed sql.NullTime
		if err := rows.Scan(
			&song.ID, &song.Title, &song.Artist, &song.Album, &song.Duration,
			&song.VersionTags, &song.Source, &song.SourceID,
			&song.Status, &song.FilePath, &song.FileSize, &song.PlayCount, &lastPlayed, &song.CreatedAt,
		); err != nil {
			return nil, 0, err
		}
		if lastPlayed.Valid {
			t := lastPlayed.Time
			song.LastPlayedAt = &t
		}
		totalBytes += song.FileSize
		songs = append(songs, &song)
	}
	return songs, totalBytes, rows.Err()
}

func (s *Store) PrepareOrGetSong(ctx context.Context, song *model.Song) (*model.Song, error) {
	var out model.Song
	var lastPlayed sql.NullTime
	err := s.writeDB.QueryRowContext(ctx, `
		INSERT INTO songs (id, title, artist, album, duration, version_tags, source, source_id, status, file_path, file_size, play_count, created_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'pending', '', 0, 0, ?)
		ON CONFLICT(source, source_id) DO UPDATE SET title = songs.title
		RETURNING id, title, artist, album, duration, version_tags, source, source_id, status, file_path, file_size, play_count, last_played_at, created_at
	`,
		song.ID, song.Title, song.Artist, song.Album, song.Duration,
		song.VersionTags, song.Source, song.SourceID, song.CreatedAt,
	).Scan(
		&out.ID, &out.Title, &out.Artist, &out.Album, &out.Duration,
		&out.VersionTags, &out.Source, &out.SourceID,
		&out.Status, &out.FilePath, &out.FileSize, &out.PlayCount, &lastPlayed, &out.CreatedAt,
	)
	if err != nil {
		return nil, err
	}
	if lastPlayed.Valid {
		t := lastPlayed.Time
		out.LastPlayedAt = &t
	}
	return &out, nil
}

func (s *Store) GetSongByID(ctx context.Context, id string) (*model.Song, error) {
	var out model.Song
	var lastPlayed sql.NullTime
	err := s.readDB.QueryRowContext(ctx, `
		SELECT id, title, artist, album, duration, version_tags, source, source_id,
		       status, file_path, file_size, play_count, last_played_at, created_at
		FROM songs WHERE id = ?
	`, id).Scan(
		&out.ID, &out.Title, &out.Artist, &out.Album, &out.Duration,
		&out.VersionTags, &out.Source, &out.SourceID,
		&out.Status, &out.FilePath, &out.FileSize, &out.PlayCount, &lastPlayed, &out.CreatedAt,
	)
	if err != nil {
		return nil, err
	}
	if lastPlayed.Valid {
		t := lastPlayed.Time
		out.LastPlayedAt = &t
	}
	return &out, nil
}

func (s *Store) ResetSongPending(ctx context.Context, id string) error {
	_, err := s.writeDB.ExecContext(ctx, `
		UPDATE songs
		SET status = 'pending', file_path = '', file_size = 0
		WHERE id = ?
	`, id)
	return err
}

func (s *Store) MarkSongReady(ctx context.Context, id, filePath string, fileSize int64) (bool, error) {
	res, err := s.writeDB.ExecContext(ctx, `
		UPDATE songs
		SET status = 'ready', file_path = ?, file_size = ?
		WHERE id = ? AND status = 'pending'
	`, filePath, fileSize, id)
	if err != nil {
		return false, err
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	return affected == 1, nil
}

func (s *Store) DeleteSong(ctx context.Context, id string) (string, int64, error) {
	tx, err := s.writeDB.BeginTx(ctx, nil)
	if err != nil {
		return "", 0, err
	}
	defer tx.Rollback()

	var filePath string
	var fileSize int64
	err = tx.QueryRowContext(ctx, `SELECT file_path, file_size FROM songs WHERE id = ?`, id).Scan(&filePath, &fileSize)
	if err != nil {
		return "", 0, err
	}

	if _, err := tx.ExecContext(ctx, `DELETE FROM songs WHERE id = ?`, id); err != nil {
		return "", 0, err
	}

	if err := tx.Commit(); err != nil {
		return "", 0, err
	}
	return filePath, fileSize, nil
}

func (s *Store) BatchIncrementPlayStats(ctx context.Context, updates map[string]PlayStatUpdate) error {
	if len(updates) == 0 {
		return nil
	}
	tx, err := s.writeDB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	stmt, err := tx.PrepareContext(ctx, `
		UPDATE songs
		SET play_count = play_count + ?,
		    last_played_at = CASE
		        WHEN last_played_at IS NULL OR last_played_at < ? THEN ?
		        ELSE last_played_at
		    END
		WHERE id = ? AND status = 'ready'
	`)
	if err != nil {
		return err
	}
	defer stmt.Close()

	for id, u := range updates {
		if _, err := stmt.ExecContext(ctx, u.Delta, u.LastPlayedAt, u.LastPlayedAt, id); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (s *Store) EvictLRU(ctx context.Context, bytesToFree int64) ([]EvictedSong, error) {
	if bytesToFree <= 0 {
		return nil, nil
	}
	tx, err := s.writeDB.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	rows, err := tx.QueryContext(ctx, `
		SELECT id, file_path, file_size
		FROM songs
		WHERE status = 'ready'
		ORDER BY COALESCE(last_played_at, created_at) ASC
		LIMIT 200
	`)
	if err != nil {
		return nil, err
	}

	var candidates []EvictedSong
	var freed int64
	for rows.Next() {
		var c EvictedSong
		if err := rows.Scan(&c.ID, &c.FilePath, &c.FileSize); err != nil {
			_ = rows.Close()
			return nil, err
		}
		candidates = append(candidates, c)
		freed += c.FileSize
		if freed >= bytesToFree {
			break
		}
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, err
	}
	_ = rows.Close()

	if len(candidates) == 0 {
		return nil, nil
	}

	delStmt, err := tx.PrepareContext(ctx, `DELETE FROM songs WHERE id = ?`)
	if err != nil {
		return nil, err
	}
	defer delStmt.Close()

	for _, c := range candidates {
		if _, err := delStmt.ExecContext(ctx, c.ID); err != nil {
			return nil, err
		}
	}

	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return candidates, nil
}

func (s *Store) CreatePlaylist(ctx context.Context, pid string, songIDs []string) error {
	tx, err := s.writeDB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	if _, err := tx.ExecContext(ctx, `INSERT INTO playlists (id, current_idx) VALUES (?, 0)`, pid); err != nil {
		return err
	}

	stmt, err := tx.PrepareContext(ctx, `INSERT INTO playlist_items (playlist_id, position, song_id) VALUES (?, ?, ?)`)
	if err != nil {
		return err
	}
	defer stmt.Close()

	for i, sid := range songIDs {
		if _, err := stmt.ExecContext(ctx, pid, i, sid); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (s *Store) NextPlaylistSong(ctx context.Context, pid string) (*model.Song, bool, error) {
	var pos int
	err := s.writeDB.QueryRowContext(ctx,
		`UPDATE playlists SET current_idx = current_idx + 1 WHERE id = ? RETURNING current_idx - 1`,
		pid,
	).Scan(&pos)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, false, sql.ErrNoRows
	}
	if err != nil {
		return nil, false, err
	}

	var song model.Song
	err = s.readDB.QueryRowContext(ctx, `
		SELECT s.id, s.title, s.artist, s.album, s.duration, s.version_tags, s.file_path
		FROM playlist_items pi
		JOIN songs s ON s.id = pi.song_id
		WHERE pi.playlist_id = ? AND pi.position = ? AND s.status = 'ready'
	`, pid, pos).Scan(&song.ID, &song.Title, &song.Artist, &song.Album, &song.Duration, &song.VersionTags, &song.FilePath)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, true, nil
	}
	if err != nil {
		return nil, false, err
	}
	return &song, false, nil
}

func (s *Store) Stats(ctx context.Context) (int, int64, error) {
	var count int
	var total sql.NullInt64
	err := s.readDB.QueryRowContext(ctx, `SELECT COUNT(*), COALESCE(SUM(file_size), 0) FROM songs WHERE status = 'ready'`).Scan(&count, &total)
	return count, total.Int64, err
}
