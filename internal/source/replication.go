package source

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"
	"sluice/internal/evolution"
	"sluice/internal/pgoutput"
	"strings"
)

const Slot = "sluice"
const Publication = "sluice"

func validateCoverage(name string, actions, rows, columns bool) error {
	switch {
	case !actions:
		return fmt.Errorf("%s publication must include insert, update, delete and truncate", name)
	case !rows:
		return fmt.Errorf("%s publication must not filter rows", name)
	case !columns:
		return fmt.Errorf("%s publication must include all columns", name)
	}
	return nil
}

// ValidatePublication ensures the snapshot and the WAL cover the same rows.
func ValidatePublication(ctx context.Context, conn *pgx.Conn) error {
	rows, err := conn.Query(ctx, `SELECT n.nspname||'.'||c.relname, EXISTS(
 SELECT FROM pg_index i WHERE i.indrelid=c.oid AND i.indisprimary),c.relreplident::text,
 pub.pubinsert AND pub.pubupdate AND pub.pubdelete AND pub.pubtruncate,
 p.rowfilter IS NULL,
 NOT EXISTS (SELECT FROM pg_attribute a WHERE a.attrelid=c.oid AND a.attnum>0
   AND NOT a.attisdropped AND NOT (a.attname=ANY(p.attnames)))
 FROM pg_publication_tables p JOIN pg_namespace n ON p.schemaname=n.nspname
 JOIN pg_publication pub ON pub.pubname=p.pubname
 JOIN pg_class c ON c.relnamespace=n.oid AND c.relname=p.tablename WHERE p.pubname=$1`, Publication)
	if err != nil {
		return err
	}
	defer rows.Close()
	count := 0
	for rows.Next() {
		var name, identity string
		var pk, actions, allRows, columns bool
		if err := rows.Scan(&name, &pk, &identity, &actions, &allRows, &columns); err != nil {
			return err
		}
		if err := validateCoverage(name, actions, allRows, columns); err != nil {
			return err
		}
		if !pk || identity != "d" {
			return fmt.Errorf("%s requires primary key and REPLICA IDENTITY DEFAULT", name)
		}
		count++
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if count == 0 {
		return errors.New("empty or missing publication sluice")
	}
	fields, err := conn.Query(ctx, `SELECT p.schemaname||'.'||p.tablename||'.'||a.attname, a.atttypid
 FROM pg_publication_tables p JOIN pg_namespace n ON p.schemaname=n.nspname
 JOIN pg_class c ON c.relnamespace=n.oid AND c.relname=p.tablename
 JOIN pg_attribute a ON a.attrelid=c.oid AND a.attnum>0 AND NOT a.attisdropped
 WHERE p.pubname=$1 ORDER BY 1`, Publication)
	if err != nil {
		return err
	}
	defer fields.Close()
	var unsupported []string
	for fields.Next() {
		var column string
		var oid uint32
		if err := fields.Scan(&column, &oid); err != nil {
			return err
		}
		if !evolution.Supported(oid) {
			unsupported = append(unsupported, column)
		}
	}
	if err := fields.Err(); err != nil {
		return err
	}
	if len(unsupported) > 0 {
		return fmt.Errorf("unsupported PostgreSQL columns: %s", strings.Join(unsupported, ", "))
	}
	return nil
}

// LockStartup serializes the preflight check with slot creation. Closing the
// session releases it once the replication connection owns the slot.
func LockStartup(ctx context.Context, db *pgx.Conn) error {
	var locked bool
	if err := db.QueryRow(ctx, "SELECT pg_try_advisory_lock(hashtextextended('sluice.bootstrap',0))").Scan(&locked); err != nil {
		return err
	}
	if !locked {
		return errors.New("another source startup or bootstrap is active")
	}
	return nil
}

type Connection struct {
	*pgconn.PgConn
	dsn string
}

// Open validates the publication and refuses implicit slot recreation. Creating
// a slot on an existing database intentionally omits history (stream-only mode).
func Open(ctx context.Context, dsn string, init bool) (*Connection, uint64, error) {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		return nil, 0, fmt.Errorf("connect source: %w", err)
	}
	defer conn.Close(ctx)
	if err := LockStartup(ctx, conn); err != nil {
		return nil, 0, err
	}
	if err := ValidatePublication(ctx, conn); err != nil {
		return nil, 0, err
	}
	var boot bool
	if err := conn.QueryRow(ctx, "SELECT to_regclass('sluice_internal.bootstrap') IS NOT NULL").Scan(&boot); err != nil {
		return nil, 0, err
	}
	var floor pglogrepl.LSN
	if boot {
		var phase, point string
		err := conn.QueryRow(ctx, "SELECT phase,COALESCE(point::text,'') FROM sluice_internal.bootstrap WHERE slot=$1", Slot).Scan(&phase, &point)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return nil, 0, err
		}
		if err == nil {
			if init {
				return nil, 0, errors.New("refusing stream-only slot initialization over a bootstrap generation")
			}
			if phase != "done" {
				return nil, 0, errors.New("incomplete bootstrap, resume with -snapshot")
			}
			floor, err = pglogrepl.ParseLSN(point)
			if err != nil {
				return nil, 0, err
			}
		}
	}
	if init {
		if _, err := conn.Exec(ctx, `select pg_create_logical_replication_slot('sluice','pgoutput')`); err != nil {
			return nil, 0, fmt.Errorf("initialize slot: %w", err)
		}
	}
	var position string
	err = conn.QueryRow(ctx, `SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name=$1 AND database=current_database() AND plugin='pgoutput' AND wal_status<>'lost'`, Slot).Scan(&position)
	if err != nil {
		return nil, 0, fmt.Errorf("cannot read usable sluice slot, check WAL retention and re-snapshot if lost: %w", err)
	}
	start, err := pglogrepl.ParseLSN(position)
	if err != nil {
		return nil, 0, err
	}
	start = max(start, floor)
	cfg, err := pgconn.ParseConfig(dsn)
	if err != nil {
		return nil, 0, err
	}
	cfg.RuntimeParams["replication"] = "database"
	c, err := pgconn.ConnectConfig(ctx, cfg)
	if err != nil {
		return nil, 0, err
	}
	err = pglogrepl.StartReplication(ctx, c, Slot, start, pglogrepl.StartReplicationOptions{Mode: pglogrepl.LogicalReplication, PluginArgs: []string{"proto_version '1'", "publication_names 'sluice'", "messages 'true'"}})
	if err != nil {
		c.Close(ctx)
		return nil, 0, fmt.Errorf("start pgoutput: %w", err)
	}
	return &Connection{c, dsn}, uint64(start), nil
}

// Feedback is only sent by the reader. Never use the keepalive's server WAL
// end as the local flush position, even when the server requests an immediate reply.
// A periodic transactional logical message releases idle WAL without inventing a row.
func (s *Stream) Run(ctx context.Context, c *Connection) error {
	dec := pgoutput.New()
	setup, cancel := context.WithTimeout(ctx, 10*time.Second)
	metadata, err := pgx.Connect(setup, c.dsn)
	cancel()
	if err != nil {
		return fmt.Errorf("open relation metadata: %w", err)
	}
	defer metadata.Close(ctx)
	s.feedback = func() error {
		if err := c.Conn().SetWriteDeadline(time.Now().Add(5 * time.Second)); err != nil {
			return err
		}
		if err := pglogrepl.SendStandbyStatusUpdate(ctx, c.PgConn, pglogrepl.StandbyStatusUpdate{WALWritePosition: pglogrepl.LSN(s.Confirmed)}); err != nil {
			return fmt.Errorf("standby feedback: %w", err)
		}
		return c.Conn().SetWriteDeadline(time.Time{})
	}
	defer func() { s.feedback = nil }()
	next := time.Now()
	heartbeat := next.Add(15 * time.Second)
	for ctx.Err() == nil {
		if !time.Now().Before(next) {
			if err := s.feedback(); err != nil {
				return err
			}
			next = time.Now().Add(feedbackInterval)
			if !time.Now().Before(heartbeat) && s.tx.Kind == 0 {
				beat, cancel := context.WithTimeout(ctx, 5*time.Second)
				_, err := metadata.Exec(beat, "SELECT pg_logical_emit_message(true,'sluice','idle')")
				cancel()
				if err != nil {
					return fmt.Errorf("emit idle WAL heartbeat: %w", err)
				}
				heartbeat = time.Now().Add(15 * time.Second)
			}
		}
		read, cancel := context.WithDeadline(ctx, next)
		raw, err := c.ReceiveMessage(read)
		cancel()
		if pgconn.Timeout(err) {
			continue
		}
		if err != nil {
			return fmt.Errorf("read WAL: %w", err)
		}
		switch m := raw.(type) {
		case *pgproto3.ErrorResponse:
			return pgconn.ErrorResponseToPgError(m)
		case *pgproto3.CopyData:
			if len(m.Data) == 0 {
				return errors.New("empty copy data")
			}
			switch m.Data[0] {
			case pglogrepl.PrimaryKeepaliveMessageByteID:
				k, err := pglogrepl.ParsePrimaryKeepaliveMessage(m.Data[1:])
				if err != nil {
					return err
				}
				if k.ReplyRequested {
					next = time.Time{}
				}
			case pglogrepl.XLogDataByteID:
				x, err := pglogrepl.ParseXLogData(m.Data[1:])
				if err != nil {
					return err
				}
				msg, err := dec.Decode(x.WALData)
				if err != nil {
					return fmt.Errorf("decode at %s: %w", x.WALStart, err)
				}
				if msg.Kind == 'R' {
					if err := annotateRelation(ctx, metadata, msg); err != nil {
						return err
					}
				}
				if err := s.Apply(ctx, msg); err != nil {
					return err
				}
			default:
				return fmt.Errorf("unexpected WAL data %x", m.Data[0])
			}
		default:
			return fmt.Errorf("unexpected replication message %T", raw)
		}
	}
	return ctx.Err()
}

// pgoutput omits nullability and defaults. Fail closed if the current
// catalog cannot prove the new field requires no historical backfill.
func annotateRelation(ctx context.Context, db *pgx.Conn, msg pgoutput.Message) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	rows, err := db.Query(ctx, `SELECT attname,atttypid,atttypmod FROM pg_attribute
 WHERE attrelid=$1 AND attnum>0 AND NOT attisdropped AND NOT attnotnull
 AND NOT atthasdef AND NOT atthasmissing AND attgenerated=''`, msg.RelationID)
	if err != nil {
		return fmt.Errorf("inspect relation: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var name string
		var oid uint32
		var mod int32
		if err := rows.Scan(&name, &oid, &mod); err != nil {
			return err
		}
		for i, c := range msg.Columns {
			if c.Name == name && c.OID == oid && c.Modifier == mod {
				msg.Columns[i].NullableAddition = true
			}
		}
	}
	return rows.Err()
}
