#!/usr/bin/env bash
# Use the installed canonical Compose runtime. This creates a new B1-only DB and warehouse.
set -euo pipefail
umask 077
case "$1" in
  1000) sizes=(1000); kind=real-sample ;;
  10000) sizes=(1000 10000); kind=real-sample ;;
  100000) sizes=(1000 10000 100000); kind=real-sample ;;
  210250) sizes=(1000 10000 100000 full); kind=real ;;
  *) printf 'Specify 1000, 10000, 100000, or 210250 distinct candidates.\n' >&2; exit 64 ;;
esac
count=$1
stamp=$(date -u +%Y%m%d%H%M%S)
db="prismalake_b1_${count}_$stamp"
run="b1-${count}-$stamp"
out="artifacts/benchmark-execution/final-seed42/$run"
warehouse="file:///warehouse/$run/source"
mkdir "$out"
python3 - "$count" "$out" <<'PY'
import csv
import itertools
import json
import sys
from pathlib import Path

count, folder = int(sys.argv[1]), Path(sys.argv[2])
base = Path("artifacts/djinni")
sources = {"candidates": (base / "full", count), "jobs": (base / "sample-200-seed42", 1)}
report = {"mode": "sample", "tables": {}}
for entity, (root, limit) in sources.items():
    data = json.loads((root / "report.json").read_text())
    stamp = data["simulated_updated_at"]
    assert report.setdefault("simulated_updated_at", stamp) == stamp
    with (root / f"{entity}.csv").open(newline="", encoding="utf-8") as handle, \
         (folder / f"{entity}.csv").open("w", newline="", encoding="utf-8") as output:
        # Preserve the prepared CSV's distinction between NULL and a quoted empty string.
        consumed = []
        def lines():
            for line in handle:
                consumed.append(line)
                yield line
        reader = csv.reader(lines())
        seen = 0
        for row in itertools.islice(reader, limit + 1):
            output.writelines(consumed)
            consumed.clear()
            seen += 1
        assert seen == limit + 1, (entity, seen)
    report["tables"][f"app.{entity}"] = {"final_rows": limit}
(folder / "report.json").write_text(json.dumps(report, indent=2) + "\n")
PY
docker compose -p prismalake up -d --no-recreate --wait postgres spark
docker compose -p prismalake exec -T postgres bash -s -- --database-only "$db" < infrastructure/init-postgres.sh
spark() {
  docker compose -p prismalake exec -T \
    -e PRISMALAKE_LOCAL_POSTGRES_DATABASE="$db" \
    -e PRISMALAKE_LOCAL_WAREHOUSE="$warehouse" spark pl-python "$@"
}
spark -m scripts.load_djinni --config conf/local.yaml load --mode sample --input "$out"
for stage in ingest features; do
  spark -m scripts.run_pipeline --config conf/local.yaml --run-id "$run" --stage "$stage" \
    2>&1 | tee "$out/$stage.log"
done
spark - "$run" "$count" <<'PY'
import json
import sys
from pathlib import Path

from pyspark.sql import functions as sf

from common.config import load_config
from common.run_inputs import pinned_snapshot
from common.spark import create_spark
from common.tables import read_table

run, limit = sys.argv[1:]
# Export only embeddings and duplicate-safe IDs, with no source text.
config = load_config("conf/local.yaml")
spark = create_spark(config, "B1 feature-only embedding export")

def features(table):
    pin = pinned_snapshot(spark, config, table, run)
    assert pin is not None, table
    return read_table(spark, config, table, snapshot_id=pin).where(sf.col("run_id") == run)

output = Path("/tmp") / run
output.mkdir()
candidates = features("lake.candidate_features")
counts = candidates.agg(sf.count("*"), sf.countDistinct("id")).first()
assert counts[0] == counts[1] == int(limit)
with (output / "vectors.jsonl").open("w") as stream:
    for row in candidates.select("id", "embedding").orderBy("id").toLocalIterator():
        stream.write(json.dumps(row.asDict(), separators=(",", ":")) + "\n")
(job,) = features("lake.job_features").select("embedding", "model_version").collect()
(output / "query.json").write_text(json.dumps(job.embedding))
(output / "model-version").write_text(job.model_version)
spark.stop()
PY
model=$(docker compose -p prismalake exec -T spark cat "/tmp/$run/model-version")
spark -m scripts.benchmark_postgres --config conf/local.yaml --output "/tmp/$run/B1.json" \
  --dataset "Djinni $count distinct real candidates / fixed seed-42 job" --data-kind "$kind" \
  --repeats 5 --warmup 1 b1 --sizes "${sizes[@]}" --expected-full-candidates 210250 \
  --vectors "/tmp/$run/vectors.jsonl" --query-vector "/tmp/$run/query.json" --embedding-model "$model"
docker compose -p prismalake exec -T spark cat "/tmp/$run/B1.json" > "$out/B1.json"
printf 'B1 results: %s/B1.json\n' "$out"
