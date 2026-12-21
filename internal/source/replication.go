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
	"sluice/internal/pgoutput"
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

// Open validates the publication and refuses implicit slot recreation. Creating
// a slot on an existing database intentionally omits history (stream-only mode).
func Open(ctx context.Context, dsn string, init bool) (*pgconn.PgConn, uint64, error) {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		return nil, 0, fmt.Errorf("connect source: %w", err)
	}
	defer conn.Close(ctx)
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
		return nil, 0, err
	}
	defer rows.Close()
	count := 0
	for rows.Next() {
		var name, identity string
		var pk, actions, allRows, columns bool
		if err := rows.Scan(&name, &pk, &identity, &actions, &allRows, &columns); err != nil {
			return nil, 0, err
		}
		if err := validateCoverage(name, actions, allRows, columns); err != nil {
			return nil, 0, err
		}
		if !pk || identity != "d" {
			return nil, 0, fmt.Errorf("%s requires primary key and REPLICA IDENTITY DEFAULT", name)
		}
		count++
	}
	if err := rows.Err(); err != nil {
		return nil, 0, err
	}
	if count == 0 {
		return nil, 0, errors.New("empty or missing publication sluice")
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
	cfg, err := pgconn.ParseConfig(dsn)
	if err != nil {
		return nil, 0, err
	}
	cfg.RuntimeParams["replication"] = "database"
	c, err := pgconn.ConnectConfig(ctx, cfg)
	if err != nil {
		return nil, 0, err
	}
	err = pglogrepl.StartReplication(ctx, c, Slot, start, pglogrepl.StartReplicationOptions{Mode: pglogrepl.LogicalReplication, PluginArgs: []string{"proto_version '1'", "publication_names 'sluice'"}})
	if err != nil {
		c.Close(ctx)
		return nil, 0, fmt.Errorf("start pgoutput: %w", err)
	}
	return c, uint64(start), nil
}

// Feedback is only sent by the reader. Never use the keepalive's server WAL
// end as the local flush position, even when the server requests an immediate reply.
// Until S6 adds a published heartbeat, unrelated WAL can accumulate during idle periods.
func (s *Stream) Run(ctx context.Context, c *pgconn.PgConn) error {
	dec := pgoutput.New()
	s.feedback = func() error {
		if err := c.Conn().SetWriteDeadline(time.Now().Add(5 * time.Second)); err != nil {
			return err
		}
		if err := pglogrepl.SendStandbyStatusUpdate(ctx, c, pglogrepl.StandbyStatusUpdate{WALWritePosition: pglogrepl.LSN(s.Confirmed)}); err != nil {
			return fmt.Errorf("standby feedback: %w", err)
		}
		return c.Conn().SetWriteDeadline(time.Time{})
	}
	defer func() { s.feedback = nil }()
	next := time.Now()
	for ctx.Err() == nil {
		if !time.Now().Before(next) {
			if err := s.feedback(); err != nil {
				return err
			}
			next = time.Now().Add(feedbackInterval)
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
