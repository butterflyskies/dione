import hashlib
import json
from pathlib import Path
import subprocess

ROOT = Path("<RUNTIME_REVIEW_CLONE>")
EVIDENCE = Path("<AUTHOR_CLONE>/.openrig/persistence/proofs/pr467-final-9ea2204")
HEAD = "9ea2204ca18e90d2cb46c385f13e83efac5506f6"
record_checks = {}
for metadata_path in sorted(EVIDENCE.glob("*.json")):
    if metadata_path.name == "source-prep.json":
        continue
    data = json.loads(metadata_path.read_text())
    raw = EVIDENCE / (data["name"] + ".raw.log")
    record_checks[metadata_path.stem] = {
        "head_matches": data["head"] == HEAD,
        "raw_sha256_matches": hashlib.sha256(raw.read_bytes()).hexdigest() == data["raw_sha256"],
        "raw_bytes_match": raw.stat().st_size == data["raw_bytes"],
        "exit_code": data["exit_code"],
        "jobs": data["environment_whitelist"].get("CARGO_BUILD_JOBS"),
        "live_test_thread_id": data["environment_whitelist"].get("DIONE_LIVE_TEST_THREAD_ID"),
        "timed": bool(data.get("started_utc") and data.get("ended_utc")),
    }
source = json.loads((EVIDENCE / "source-prep.json").read_text())
source_checks = {}
for name, expected in source["source_sha256"].items():
    content = subprocess.check_output(["git", "show", f"{HEAD}:{name}"], cwd=ROOT)
    source_checks[name] = hashlib.sha256(content).hexdigest() == expected
result = {
    "head": HEAD,
    "source_head_matches": source["head"] == HEAD,
    "source_clean_status": source["status"] == "",
    "source_hash_matches": source_checks,
    "records": record_checks,
    "all_record_hashes_match": all(item["head_matches"] and item["raw_sha256_matches"] and item["raw_bytes_match"] for item in record_checks.values()),
}
path = Path(__file__).with_name("evidence-check.json")
path.write_text(json.dumps(result, indent=2) + "\n")
print(json.dumps({"records": len(record_checks), "all_record_hashes_match": result["all_record_hashes_match"], "all_source_hashes_match": all(source_checks.values()), "nonzero": {name: item["exit_code"] for name, item in record_checks.items() if item["exit_code"] != 0}}, indent=2))
