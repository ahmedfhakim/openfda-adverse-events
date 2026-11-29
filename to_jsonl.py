import json
from pathlib import Path

out_dir = Path("landing_jsonl")
out_dir.mkdir(exist_ok=True)

for page in sorted(Path("landing").glob("2025*_page*.json")):
    data = json.loads(page.read_text())
    with (out_dir / f"{page.stem}.jsonl").open("w") as f:
        for r in data["results"]:
            patient = r.get("patient", {})
            slim = {
                "safetyreportid": r.get("safetyreportid"),
                "safetyreportversion": r.get("safetyreportversion"),
                "receivedate": r.get("receivedate"),
                "patient": {
                    "drug": [
                        {
                            "medicinalproduct": d.get("medicinalproduct"),
                            "drugcharacterization": d.get("drugcharacterization"),
                            "openfda": {"generic_name": d.get("openfda", {}).get("generic_name")},
                        }
                        for d in patient.get("drug", [])
                    ],
                    "reaction": [
                        {"reactionmeddrapt": x.get("reactionmeddrapt")}
                        for x in patient.get("reaction", [])
                    ],
                },
            }
            f.write(json.dumps(slim) + "\n")   # one report per line

print("Converted", len(list(out_dir.glob("*.jsonl"))), "files")
