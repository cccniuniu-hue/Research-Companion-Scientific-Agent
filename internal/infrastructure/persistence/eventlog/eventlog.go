// Package eventlog 的 Postgres 实现。表在首次使用时自动创建（IF NOT EXISTS），
// 只做 INSERT / SELECT，不提供 UPDATE / DELETE——账本只追加。
package eventlog

import (
	"database/sql"
	"sync"

	domain "agi-assistant/internal/domain/memory/eventlog"
	"agi-assistant/internal/pkg/logger"
)

// PGStore 是 Postgres 账本。db 为 nil 时所有方法返回错误（调用方应回退到内存实现）。
type PGStore struct {
	db   *sql.DB
	once sync.Once
	err  error
}

// NewPGStore 创建 PG 账本。
func NewPGStore(db *sql.DB) *PGStore { return &PGStore{db: db} }

func (s *PGStore) ensure() error {
	s.once.Do(func() {
		if s.db == nil {
			s.err = sql.ErrConnDone
			return
		}
		for _, stmt := range []string{
			`CREATE TABLE IF NOT EXISTS event_log (
				event_id     TEXT PRIMARY KEY,
				user_id      TEXT NOT NULL,
				kind         TEXT NOT NULL,
				name         TEXT NOT NULL DEFAULT '',
				content      TEXT NOT NULL,
				content_hash TEXT NOT NULL,
				created_at   TIMESTAMP NOT NULL DEFAULT NOW()
			)`,
			`CREATE INDEX IF NOT EXISTS idx_event_log_user ON event_log(user_id, created_at DESC)`,
		} {
			if _, err := s.db.Exec(stmt); err != nil {
				s.err = err
				logger.L().Warn("event_log init failed", "err", err)
				return
			}
		}
	})
	return s.err
}

// Append 实现 domain.Store。
func (s *PGStore) Append(e domain.Event) (domain.Event, error) {
	if err := s.ensure(); err != nil {
		return domain.Event{}, err
	}
	e = domain.Normalize(e)
	_, err := s.db.Exec(
		`INSERT INTO event_log (event_id, user_id, kind, name, content, content_hash, created_at)
		 VALUES ($1, $2, $3, $4, $5, $6, $7)`,
		e.ID, e.UserID, e.Kind, e.Name, e.Content, e.ContentHash, e.CreatedAt,
	)
	if err != nil {
		return domain.Event{}, err
	}
	return e, nil
}

// Get 实现 domain.Store。
func (s *PGStore) Get(userID, id string) (domain.Event, error) {
	if err := s.ensure(); err != nil {
		return domain.Event{}, err
	}
	var e domain.Event
	err := s.db.QueryRow(
		`SELECT event_id, user_id, kind, name, content, content_hash, created_at
		 FROM event_log WHERE event_id = $1 AND user_id = $2`, id, userID,
	).Scan(&e.ID, &e.UserID, &e.Kind, &e.Name, &e.Content, &e.ContentHash, &e.CreatedAt)
	if err == sql.ErrNoRows {
		return domain.Event{}, domain.ErrNotFound
	}
	return e, err
}
