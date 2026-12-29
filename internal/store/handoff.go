package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"time"
)

// Each accepted job retains its ID, schedule and attempts. No event, memory,
// topic or evidence row changes here. Keep a durable record even after the
// normal queue purges completed work and removes its worker enrollment.
type handoffAudit struct {
	Plan    string `json:"plan_id"`
	At      string `json:"adopted_at"`
	Kind    string `json:"job_type"`
	Payload string `json:"source_payload_sha256"`
	Updates int    `json:"updates"`
}

type HandoffReport struct {
	Plan    HandoffPlan `json:"plan"`
	Adopted int         `json:"adopted_jobs"`
	Updates int         `json:"adopted_updates"`
}

var errChangedPlan = errors.New("handoff source or selection changed, stop the owner and rerun --check")

// Handoff only edits a private SQLite backup. Rebuild the plan there so all
// decisions apply to the same committed rows. A data_version guard detects
// concurrent commits to the original, including WAL-only writes. Operators
// must still keep the old writer stopped after publication.
func Handoff(ctx context.Context, source, dest string, p HandoffPolicy, confirm string) (HandoffReport, error) {
	var r HandoffReport
	if err := p.validate(); err != nil {
		return r, err
	}
	if _, err := hex.DecodeString(confirm); len(confirm) != 64 || err != nil || (!p.Summaries && !p.Consolidation) {
		return r, errors.New("handoff requires a topic adoption flag and --confirm PLAN_ID from --check")
	}
	abs, err := existing(source)
	if err != nil {
		return r, err
	}
	err = publishNew(ctx, dest, func(tmp string) error {
		return withStoppedSource(ctx, abs, func() error {
			if err := copyDatabase(ctx, abs, tmp); err != nil {
				return err
			}
			h, err := readHandoff(ctx, tmp, p)
			if err != nil {
				return err
			}
			if h.PlanID != confirm {
				return errChangedPlan
			}
			if len(h.selected) == 0 {
				return errors.New("no transferable jobs selected")
			}
			if err = h.apply(ctx, tmp); err != nil {
				return err
			}
			r = HandoffReport{Plan: h.HandoffPlan, Adopted: h.Selected, Updates: h.SelectedDirty}
			return nil
		})
	})
	if err != nil {
		return HandoffReport{}, err
	}
	return r, nil
}

func withStoppedSource(ctx context.Context, source string, copyAndApply func() error) error {
	info, err := os.Stat(source)
	if err != nil {
		return err
	}
	db, err := sql.Open("sqlite", uri(source, "mode=ro&_pragma=query_only(1)&_pragma=trusted_schema(0)"))
	if err != nil {
		return err
	}
	defer db.Close()
	conn, err := db.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	var before, after int64
	const version = "PRAGMA data_version"
	if err = conn.QueryRowContext(ctx, version).Scan(&before); err != nil {
		return err
	}
	if err = copyAndApply(); err != nil {
		return err
	}
	if err = conn.QueryRowContext(ctx, version).Scan(&after); err != nil {
		return err
	}
	end, err := os.Stat(source)
	if err != nil || !os.SameFile(info, end) || before != after {
		return errChangedPlan
	}
	return nil
}

func (h handoff) apply(ctx context.Context, tmp string) (err error) {
	// The private backup has no competing writer. Normal WAL locking lets
	// SQLite checkpoint and clean up the shared memory used by preflight.
	db, err := sql.Open("sqlite", uri(tmp, "mode=rw&_pragma=foreign_keys(1)&_pragma=trusted_schema(0)&_pragma=synchronous(FULL)"))
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, db.Close()) }()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	at := ISOTime(time.Now())
	for _, a := range h.selected {
		if err = a.enroll(ctx, tx, h.PlanID, at); err != nil {
			return err
		}
	}
	if err = checkDatabase(ctx, tx, "main"); err != nil {
		return err
	}
	return tx.Commit()
}

func (a adoption) enroll(ctx context.Context, tx *sql.Tx, plan, at string) error {
	key, raw := consolidationKey+a.id, a.raw
	if a.kind == summaryType {
		// Reuse the worker's normal revision binding. Only the exact current
		// dirty stamps for this topic may be acknowledged by the new owner.
		rev, err := newID("rev")
		if err != nil {
			return err
		}
		data, err := json.Marshal(summaryPayload{Topic: a.topic, Model: a.model, Revision: rev})
		if err != nil {
			return err
		}
		key, raw = summaryJob+a.id, string(data)
		res, err := tx.ExecContext(ctx, `INSERT INTO meta(key,value)
			SELECT ?||u.memory_id,u.created_at FROM topic_updates u
			JOIN memories m ON m.id=u.memory_id AND m.topic=u.topic WHERE u.topic=?`, summaryDirty, a.topic)
		if err != nil {
			return err
		}
		if n, err := res.RowsAffected(); err != nil || n != int64(a.updates) || n == 0 {
			return errChangedPlan
		}
		if err = fenceRows(ctx, tx, `UPDATE jobs SET payload_json=? WHERE id=? AND job_type=? AND payload_json=?
			AND status='pending' AND attempts=0 AND locked_at IS NULL AND last_error IS NULL`, raw, a.id, a.kind, a.raw); err != nil {
			return err
		}
	} else if a.kind != consolidationType {
		return errors.New("unsupported job handoff")
	}
	// No upsert: a conflicting marker must roll back the whole handoff.
	if err := fenceRows(ctx, tx, `INSERT INTO meta(key,value)
		SELECT ?,payload_json FROM jobs WHERE id=? AND job_type=? AND payload_json=?
		AND status='pending' AND attempts=0 AND locked_at IS NULL AND last_error IS NULL`, key, a.id, a.kind, raw); err != nil {
		return err
	}
	audit, err := json.Marshal(handoffAudit{
		Plan: plan, At: at, Kind: a.kind, Payload: fmt.Sprintf("%x", sha256.Sum256([]byte(a.raw))), Updates: a.updates,
	})
	if err != nil {
		return err
	}
	return fenceRows(ctx, tx, "INSERT INTO meta(key,value) VALUES(?,?)", handoffKey+a.id, string(audit))
}
