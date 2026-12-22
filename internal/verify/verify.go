// Package verify independently compares PostgreSQL rows with DuckDB's Iceberg reader.
package verify

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/csv"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"os/exec"

	"sluice/internal/contract"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

type Difference struct {
	Key        string `json:"key"`
	Kind       string `json:"kind"`
	SourceHash string `json:"source_hash,omitempty"`
	LakeHash   string `json:"lake_hash,omitempty"`
}
type Report struct {
	SourceCount int          `json:"source_count"`
	LakeCount   int          `json:"lake_count"`
	Differences []Difference `json:"differences"`
}
type row struct {
	key  string
	hash string
}

// Compare streams rows ordered by the encoded primary key, retaining at most one
// row from each side at a time. Both engines hash identical UTF-8 hex encodings.
func Compare(ctx context.Context, db *pgx.Conn, topic, metadataURI, endpoint string, masks ...contract.Mask) (Report, error) {
	if db == nil {
		return Report{}, fmt.Errorf("nil PostgreSQL connection")
	}
	schema, table, err := splitTopic(topic)
	if err != nil {
		return Report{}, err
	}
	if metadataURI == "" || !strings.HasPrefix(metadataURI, "s3://") {
		return Report{}, fmt.Errorf("invalid Iceberg metadata URI")
	}
	if endpoint == "" {
		return Report{}, fmt.Errorf("empty object-store endpoint")
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	cols, keys, err := columnsAndKeys(ctx, db, schema, table)
	if err != nil {
		return Report{}, err
	}
	cols = (contract.Contract{PII: masks}).Visible(cols)
	pgExpr := encodedColumns(cols, "t", false, false, masks...)
	pgKey := encodedColumns(keys, "t", true, false)
	pRows, err := db.Query(ctx, "SELECT ("+pgKey+") COLLATE \"C\" AS sluice_key,"+pgExpr+" FROM "+quote(schema)+"."+quote(table)+" AS t ORDER BY 1")
	if err != nil {
		return Report{}, err
	}
	defer pRows.Close()
	duckExpr := encodedColumns(cols, "t", false, true)
	duckKey := encodedColumns(keys, "t", true, true)
	sql := fmt.Sprintf(`LOAD httpfs; LOAD iceberg;
 CREATE SECRET (TYPE s3, KEY_ID getenv('AWS_ACCESS_KEY_ID'), SECRET getenv('AWS_SECRET_ACCESS_KEY'), REGION getenv('AWS_REGION'), ENDPOINT getenv('DUCKDB_S3_ENDPOINT'), URL_STYLE 'path', USE_SSL getenv('DUCKDB_S3_USE_SSL')='true');
 SELECT %s AS sluice_key,%s FROM iceberg_scan(%s) AS t ORDER BY 1;
`, duckKey, duckExpr, sqlString(metadataURI))
	cmd := exec.CommandContext(ctx, "duckdb", "-csv", "-noheader", ":memory:")
	cmd.Env = append(os.Environ(), "DUCKDB_S3_ENDPOINT="+strings.TrimPrefix(strings.TrimPrefix(endpoint, "http://"), "https://"), "DUCKDB_S3_USE_SSL="+fmt.Sprint(strings.HasPrefix(endpoint, "https://")))
	if os.Getenv("AWS_ACCESS_KEY_ID") == "" || os.Getenv("AWS_SECRET_ACCESS_KEY") == "" {
		return Report{}, fmt.Errorf("AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY must be set")
	}
	cmd.Stdin = strings.NewReader(sql)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return Report{}, err
	}
	stderr := new(strings.Builder)
	cmd.Stderr = stderr
	if err = cmd.Start(); err != nil {
		return Report{}, fmt.Errorf("start DuckDB: %w", err)
	}
	waited := false
	defer func() {
		if !waited {
			cancel()
			_ = stdout.Close()
			_ = cmd.Wait()
		}
	}()
	reader := csv.NewReader(bufio.NewReader(stdout))
	secret, secretErr := reader.Read()
	if secretErr != nil || len(secret) != 1 || secret[0] != "true" {
		return Report{}, fmt.Errorf("DuckDB secret setup failed: %v %v", secret, secretErr)
	}
	reader.FieldsPerRecord = len(cols) + 1
	dr, derr := readDuck(reader)
	pr, perr := readPG(pRows, len(cols)+1)
	report := Report{Differences: []Difference{}}
	for perr == nil || derr == nil {
		switch {
		case perr == nil && derr == nil && pr.key == dr.key:
			report.SourceCount++
			report.LakeCount++
			if pr.hash != dr.hash {
				report.Differences = append(report.Differences, Difference{pr.key, "different", pr.hash, dr.hash})
			}
			pr, perr = readPG(pRows, len(cols)+1)
			dr, derr = readDuck(reader)
		case perr == nil && (derr == io.EOF || pr.key < dr.key):
			report.SourceCount++
			report.Differences = append(report.Differences, Difference{pr.key, "missing_in_lake", pr.hash, ""})
			pr, perr = readPG(pRows, len(cols)+1)
		case derr == nil && (perr == io.EOF || dr.key < pr.key):
			report.LakeCount++
			report.Differences = append(report.Differences, Difference{dr.key, "extra_in_lake", "", dr.hash})
			dr, derr = readDuck(reader)
		default:
			return report, fmt.Errorf("comparison ordering failure: PostgreSQL=%v DuckDB=%v", perr, derr)
		}
	}
	if perr != io.EOF {
		return report, perr
	}
	if derr != io.EOF {
		return report, fmt.Errorf("read DuckDB: %w", derr)
	}
	if err := pRows.Err(); err != nil {
		return report, err
	}
	waited = true
	if err := cmd.Wait(); err != nil {
		return report, fmt.Errorf("DuckDB query: %w: %s", err, stderr.String())
	}
	return report, nil
}
func readDuck(r *csv.Reader) (row, error) {
	v, e := r.Read()
	if e != nil {
		return row{}, e
	}
	return row{v[0], hashStrings(v[1:])}, nil
}
func readPG(r pgx.Rows, n int) (row, error) {
	if !r.Next() {
		if e := r.Err(); e != nil {
			return row{}, e
		}
		return row{}, io.EOF
	}
	var key string
	vals := make([]string, n-1)
	dst := make([]any, n)
	dst[0] = &key
	for i := range vals {
		dst[i+1] = &vals[i]
	}
	if e := r.Scan(dst...); e != nil {
		return row{}, e
	}
	return row{key, hashStrings(vals)}, nil
}
func columnsAndKeys(ctx context.Context, db *pgx.Conn, schema, table string) ([]string, []string, error) {
	rows, err := db.Query(ctx, `SELECT c.column_name, COALESCE(k.ord,0) AS pk_order
 FROM information_schema.columns c
 JOIN pg_class r ON r.relname=c.table_name
 JOIN pg_namespace n ON n.oid=r.relnamespace AND n.nspname=c.table_schema
 JOIN pg_attribute a ON a.attrelid=r.oid AND a.attname=c.column_name
 LEFT JOIN pg_index i ON i.indrelid=r.oid AND i.indisprimary
 LEFT JOIN LATERAL unnest(i.indkey::smallint[]) WITH ORDINALITY k(attnum,ord) ON k.attnum=a.attnum AND k.ord<=i.indnkeyatts
 WHERE c.table_schema=$1 AND c.table_name=$2 AND c.column_name<>'_sluice_key'
 ORDER BY CASE WHEN k.ord IS NULL THEN 1 ELSE 0 END,k.ord,c.ordinal_position`, schema, table)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()
	cols := []string{}
	keys := []string{}
	for rows.Next() {
		var c string
		var pk int
		if err := rows.Scan(&c, &pk); err != nil {
			return nil, nil, err
		}
		cols = append(cols, c)
		if pk > 0 {
			keys = append(keys, c)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, nil, err
	}
	if len(keys) == 0 {
		return nil, nil, fmt.Errorf("%s has no primary key", schema+"."+table)
	}
	return cols, keys, nil
}
func encodedColumns(cols []string, alias string, key bool, duck bool, masks ...contract.Mask) string {
	parts := make([]string, len(cols))
	for i, c := range cols {
		q := alias + "." + quote(c)
		enc := "encode(convert_to(format('%s'," + q + "),'UTF8'),'hex')"
		for _, mask := range masks {
			if mask.Column == c && mask.Action == "hash" {
				enc = "encode(convert_to(encode(sha256(convert_to(format('%s'," + q + "),'UTF8')),'hex'),'UTF8'),'hex')"
			}
		}
		if duck {
			enc = "lower(hex(" + q + "::varchar))"
		}
		parts[i] = "CASE WHEN " + q + " IS NULL THEN 'n' ELSE 'v'||" + enc + " END"
	}
	if key {
		return "concat_ws('/'," + strings.Join(parts, ", ") + ")"
	}
	return strings.Join(parts, ",")
}
func splitTopic(s string) (string, string, error) {
	p := strings.Split(s, ".")
	if len(p) != 2 || p[0] == "" || p[1] == "" {
		return "", "", fmt.Errorf("topic must be schema.table")
	}
	for _, v := range p {
		for _, r := range v {
			if !(r == '_' || r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9') {
				return "", "", fmt.Errorf("invalid topic identifier")
			}
		}
	}
	return p[0], p[1], nil
}
func quote(s string) string     { return `"` + strings.ReplaceAll(s, `"`, `""`) + `"` }
func sqlString(s string) string { return "'" + strings.ReplaceAll(s, "'", "''") + "'" }
func hashStrings(v []string) string {
	h := sha256.New()
	for _, s := range v {
		fmt.Fprintf(h, "%d:", len(s))
		h.Write([]byte(s))
	}
	return hex.EncodeToString(h.Sum(nil))
}
