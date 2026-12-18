package store

import (
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"time"
)

// restore.go — P1-3: conditional database restore for upgrades.
//
// Policy (planner ruling): a compatible database is KEPT — migrations are
// additive. Only when the new version cannot open or integrity-check the
// database does the pre-upgrade backup get restored. The failed database
// and its WAL/SHM sidecars are preserved under .failed-<ts> names — the
// scene is never deleted — and the backup itself is hash- and
// integrity-verified before a single byte is moved.

// RestoreBackup replaces dbPath with the verified backup at backupPath.
// wantSHA, when non-empty, must match the backup's SHA-256 (the digest the
// upgrade journal recorded at backup time). The backup is copied to a
// staging file and integrity-checked BEFORE the live files are touched,
// so a corrupt backup can never make things worse.
func RestoreBackup(dbPath, backupPath, wantSHA string) error {
	if dbPath == "" || backupPath == "" {
		return errors.New("restore requires database and backup paths")
	}
	if _, err := os.Stat(backupPath); err != nil {
		return fmt.Errorf("backup missing: %w", err)
	}
	if wantSHA != "" {
		got, err := fileSHA256Hex(backupPath)
		if err != nil {
			return fmt.Errorf("hash backup: %w", err)
		}
		if !strings.EqualFold(got, wantSHA) {
			return fmt.Errorf("backup sha256 mismatch: got %s want %s", got, wantSHA)
		}
	}

	// Stage the restore as <dbPath>.restore-tmp and integrity-check THE
	// COPY — the backup file itself is never opened by sqlite.
	tmp := dbPath + ".restore-tmp"
	if err := copyFileRaw(backupPath, tmp); err != nil {
		return fmt.Errorf("stage backup: %w", err)
	}
	defer func() {
		_ = os.Remove(tmp)
		_ = os.Remove(tmp + "-wal")
		_ = os.Remove(tmp + "-shm")
	}()
	if err := sqliteIntegrityOK(tmp); err != nil {
		return fmt.Errorf("backup failed integrity_check: %w", err)
	}
	_ = os.Remove(tmp + "-wal")
	_ = os.Remove(tmp + "-shm")

	// Preserve the failed database scene: main file plus WAL/SHM
	// sidecars, renamed — never deleted — under a timestamped suffix.
	ts := time.Now().UTC().Format("20060102-150405")
	for _, suf := range []string{"", "-wal", "-shm"} {
		src := dbPath + suf
		if _, err := os.Stat(src); err == nil {
			dst := src + ".failed-" + ts
			if err := os.Rename(src, dst); err != nil {
				return fmt.Errorf("preserve failed db %s: %w", src, err)
			}
		}
	}
	if err := os.Rename(tmp, dbPath); err != nil {
		return fmt.Errorf("install restored db: %w", err)
	}
	_ = os.Chmod(dbPath, 0o600)
	return nil
}

// sqliteIntegrityOK opens path read-only-ish and runs PRAGMA
// integrity_check; every returned row must be "ok".
func sqliteIntegrityOK(path string) error {
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return err
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	rows, err := db.Query("PRAGMA integrity_check")
	if err != nil {
		return err
	}
	defer rows.Close()
	seen := false
	for rows.Next() {
		var line string
		if err := rows.Scan(&line); err != nil {
			return err
		}
		seen = true
		if strings.TrimSpace(line) != "ok" {
			return fmt.Errorf("integrity_check: %s", line)
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if !seen {
		return errors.New("integrity_check returned no rows")
	}
	return nil
}

func fileSHA256Hex(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func copyFileRaw(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.OpenFile(dst, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		_ = out.Close()
		return err
	}
	if err := out.Sync(); err != nil {
		_ = out.Close()
		return err
	}
	return out.Close()
}
