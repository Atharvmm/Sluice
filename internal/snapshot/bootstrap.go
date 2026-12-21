// Package snapshot stages an immutable SL-F1 generation before Kafka publication.
package snapshot

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"sluice/internal/event"
	"sluice/internal/source"
)

type Options struct {
	Batch      int
	Publish    func(context.Context, []event.Event) error
	AfterChunk func(int) error
}

func checkState(phase string, slot bool) error {
	switch phase {
	case "":
		if slot {
			return errors.New("refusing to bootstrap over an existing replication slot")
		}
	case "copy":
	// An abandoned copy has not published anything yet.
	case "sealed", "done":
		if !slot {
			return errors.New("bootstrap slot lost, re-snapshot into a fresh generation")
		}
	default:
		return fmt.Errorf("unknown bootstrap phase %q", phase)
	}
	return nil
}

// Bootstrap serializes copy and publication with a session advisory lock.
// A crash before seal rolls back staged chunks. A crash after seal can repeat
// only the last uncheckpointed publication with the same LSN and sequence.
func Bootstrap(ctx context.Context, dsn string, o Options) error {
	if o.Batch <= 0 || o.Publish == nil {
		return errors.New("positive batch and publisher required")
	}
	ctx, cancel := context.WithTimeout(ctx, 6*time.Hour)
	defer cancel()
	db, err := pgx.Connect(ctx, dsn)
	if err != nil {
		return fmt.Errorf("bootstrap database: %w", err)
	}
	defer db.Close(ctx)
	if err := source.LockStartup(ctx, db); err != nil {
		return err
	}
	if _, err := db.Exec(ctx, `
 CREATE SCHEMA IF NOT EXISTS sluice_internal;
 CREATE TABLE IF NOT EXISTS sluice_internal.bootstrap(
 slot text PRIMARY KEY,phase text NOT NULL,point pg_lsn,next_chunk bigint NOT NULL DEFAULT 0,total bigint NOT NULL DEFAULT 0);
 CREATE TABLE IF NOT EXISTS sluice_internal.chunks(
 chunk bigint PRIMARY KEY,body bytea NOT NULL);`); err != nil {
		return fmt.Errorf("create bootstrap state: %w", err)
	}
	if err := source.ValidatePublication(ctx, db); err != nil {
		return err
	}
	var internal bool
	if err := db.QueryRow(ctx, "SELECT EXISTS(SELECT FROM pg_publication_tables WHERE pubname='sluice' AND schemaname='sluice_internal')").Scan(&internal); err != nil {
		return err
	}
	if internal {
		return errors.New("exclude sluice_internal from publication before bootstrapping")
	}
	var phase string
	var slot bool
	if err := db.QueryRow(ctx, `SELECT COALESCE((SELECT phase FROM sluice_internal.bootstrap WHERE slot='sluice'),''),
 EXISTS(SELECT FROM pg_replication_slots WHERE slot_name='sluice' AND database=current_database() AND plugin='pgoutput' AND wal_status<>'lost')`).Scan(&phase, &slot); err != nil {
		return err
	}
	if err := checkState(phase, slot); err != nil {
		return err
	}
	if phase == "done" {
		return nil
	}
	if phase == "" {
		if _, err := db.Exec(ctx, "INSERT INTO sluice_internal.bootstrap(slot,phase) VALUES('sluice','copy')"); err != nil {
			return err
		}
	}
	if phase != "sealed" {
		if err := stage(ctx, db, dsn, slot, o); err != nil {
			return fmt.Errorf("stage export: %w", err)
		}
	}
	return deliver(ctx, db, o)
}

func stage(ctx context.Context, db *pgx.Conn, dsn string, retry bool, o Options) error {
	cfg, err := pgconn.ParseConfig(dsn)
	if err != nil {
		return err
	}
	cfg.RuntimeParams["replication"] = "database"
	exporter, err := pgconn.ConnectConfig(ctx, cfg)
	if err != nil {
		return err
	}
	defer exporter.Close(ctx)
	name := source.Slot
	// The original slot still retains WAL if an interrupted copy needs a
	// new consistent point. A temporary exporter avoids deleting that slot.
	if retry {
		name = "sluice_retry"
	}
	result, err := pglogrepl.CreateReplicationSlot(ctx, exporter, name, "pgoutput", pglogrepl.CreateReplicationSlotOptions{Temporary: retry, Mode: pglogrepl.LogicalReplication, SnapshotAction: "EXPORT_SNAPSHOT"})
	if err != nil {
		return err
	}
	if ok, _ := regexp.MatchString("^[0-9A-Fa-f-]+$", result.SnapshotName); !ok {
		return errors.New("invalid exported snapshot identifier")
	}
	reader, err := pgx.Connect(ctx, dsn)
	if err != nil {
		return err
	}
	defer reader.Close(ctx)
	tx, err := reader.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, "SET TRANSACTION SNAPSHOT '"+result.SnapshotName+"'"); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, "SET LOCAL row_security = off"); err != nil {
		return err
	}
	var ts time.Time
	if err := tx.QueryRow(ctx, "SELECT transaction_timestamp()").Scan(&ts); err != nil {
		return err
	}
	return pgx.BeginFunc(ctx, db, func(write pgx.Tx) error {
		n := 0
		err := copyRows(ctx, tx, result.ConsistentPoint, ts.UTC(), o.Batch, func(batch []event.Event) error {
			data, err := json.Marshal(batch)
			if err != nil {
				return err
			}
			if _, err := write.Exec(ctx, "INSERT INTO sluice_internal.chunks VALUES($1,$2)", n, data); err != nil {
				return err
			}
			n++
			if o.AfterChunk != nil {
				return o.AfterChunk(n)
			}
			return nil
		})
		if err != nil {
			return err
		}
		if err := tx.Commit(ctx); err != nil {
			return err
		}
		_, err = write.Exec(ctx, "UPDATE sluice_internal.bootstrap SET phase='sealed',point=$1::pg_lsn,total=$2 WHERE slot='sluice'", result.ConsistentPoint, n)
		return err
	})
}

func deliver(ctx context.Context, db *pgx.Conn, o Options) error {
	var valid bool
	if err := db.QueryRow(ctx, `SELECT EXISTS(SELECT FROM pg_replication_slots s JOIN sluice_internal.bootstrap b ON s.slot_name=b.slot WHERE b.slot='sluice' AND s.confirmed_flush_lsn<=b.point AND NOT s.active AND s.wal_status<>'lost')`).Scan(&valid); err != nil {
		return err
	}
	if !valid {
		return errors.New("slot lost, active or advanced past snapshot")
	}
	var next, total int
	if err := db.QueryRow(ctx, "SELECT next_chunk,total FROM sluice_internal.bootstrap WHERE slot='sluice' AND phase='sealed'").Scan(&next, &total); err != nil {
		return err
	}
	for ; next < total; next++ {
		var data []byte
		if err := db.QueryRow(ctx, "SELECT body FROM sluice_internal.chunks WHERE chunk=$1", next).Scan(&data); err != nil {
			return err
		}
		var rows []event.Event
		if err := json.Unmarshal(data, &rows); err != nil {
			return fmt.Errorf("decode bootstrap chunk %d: %w", next, err)
		}
		if err := o.Publish(ctx, rows); err != nil {
			return fmt.Errorf("publish bootstrap chunk %d: %w", next, err)
		}
		// Remove only acknowledged staging data and advance its cursor atomically.
		tag, err := db.Exec(ctx, `WITH sent AS (DELETE FROM sluice_internal.chunks WHERE chunk=$1 RETURNING chunk)
 UPDATE sluice_internal.bootstrap SET next_chunk=next_chunk+1 FROM sent WHERE slot='sluice' AND next_chunk=sent.chunk`, next)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return errors.New("unexpected bootstrap progress")
		}
	}
	_, err := db.Exec(ctx, "UPDATE sluice_internal.bootstrap SET phase='done' WHERE slot='sluice' AND next_chunk=total")
	return err
}
