"""Made-up dbt artifacts for tests (shared by core and Pro tests)."""
import json


def write(path, data):
    with open(path, "w") as fh:
        json.dump(data, fh)
    return str(path)


def project(tmp_path, models, runs, adapter=None, exposures=None):
    """models: {name: (materialized, parents, sql, cfg)}; runs: list of {name: seconds}."""
    nodes = {}
    for name, (mat, parents, sql, cfg) in models.items():
        nodes[f"model.p.{name}"] = {"resource_type": "model", "name": name, "original_file_path": f"models/{name}.sql",
                                     "config": {"materialized": mat, **(cfg or {})}, "raw_code": sql,
                                     "depends_on": {"nodes": [f"model.p.{x}" for x in parents]}}
    exp = {f"exposure.p.{k}": {"depends_on": {"nodes": [f"model.p.{x}" for x in v]}} for k, v in (exposures or {}).items()}
    target = tmp_path / "target"
    target.mkdir(exist_ok=True)
    man = write(target / "manifest.json", {"nodes": nodes, "exposures": exp})
    files = []
    for i, run in enumerate(runs):
        res = [{"unique_id": f"model.p.{n}", "status": "success", "execution_time": s,
                "adapter_response": (adapter or {}).get(n, {})} for n, s in run.items()]
        files.append(write(tmp_path / f"run_results_{i}.json",
                           {"metadata": {"generated_at": f"2026-12-{10 + i:02d}T00:00:00Z"}, "results": res}))
    if files:
        import shutil
        shutil.copy(files[-1], target / "run_results.json")
    return man, files
