"""SL-N1/N4. Compare committed pgbench intent with visible Iceberg history."""
import json
import subprocess
import sys
import urllib.request

batches, markers = map(int, sys.argv[1:])
if batches < 1:
    raise SystemExit("no pgbench transactions committed")
url = "http://127.0.0.1:18181/v1/namespaces/sluice/tables/public_orders_changelog"
with urllib.request.urlopen(url, timeout=10) as response:
    uri = json.load(response)["metadata-location"].replace("'", "''")
sql = f"""
LOAD httpfs; LOAD iceberg;
CREATE SECRET (TYPE s3,KEY_ID getenv('AWS_ACCESS_KEY_ID'),SECRET getenv('AWS_SECRET_ACCESS_KEY'),
 REGION 'us-east-1',ENDPOINT '127.0.0.1:19000',URL_STYLE 'path',USE_SSL false);
WITH history AS (SELECT * FROM iceberg_scan('{uri}'))
SELECT count(*), count(distinct (key_json,lsn,seq)),
 count(*) filter (op='c'),count(*) filter (op='u'),count(*) filter (op='d')
FROM history;
"""
out = subprocess.check_output(["duckdb", "-csv", "-noheader", ":memory:"],
                              input=sql, text=True, timeout=90)
total = 1 + batches * 100 + markers
want = [total, total, batches * 40, batches * 30 + markers, batches * 30]
got = list(map(int, out.strip().splitlines()[-1].split(",")))
if got != want:
    raise SystemExit(f"history differs from SQL ledger {got} != {want}")
