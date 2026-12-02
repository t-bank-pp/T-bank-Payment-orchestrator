"""Audit repeatable runtime/dev installs without reusing the developer environment."""

import argparse
import json
import os
import subprocess
import tempfile
import venv
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PROJECTS = [".", "services/executor", "libs/contracts"]


def run(command: list[str], output: Path, cwd: Path = ROOT) -> None:
    clean_env = {
        key: value for key, value in os.environ.items() if key not in {"PYTHONPATH", "PYTHONHOME"}
    }
    clean_env["PYTHONNOUSERSITE"] = "1"
    result = subprocess.run(
        command, cwd=cwd, env=clean_env, text=True, capture_output=True, timeout=600
    )
    output.write_text(result.stdout + result.stderr)
    if result.returncode:
        raise RuntimeError(f"Failed: {command[1:4]}; see {output}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=ROOT / "reports/dependencies")
    parser.add_argument("--kind", choices=["runtime", "dev", "both"], default="both")
    args = parser.parse_args()
    args.output = args.output.resolve()
    args.output.mkdir(parents=True, exist_ok=True)
    manifests = {}
    for kind in ["runtime", "dev"] if args.kind == "both" else [args.kind]:
        previous = None
        lock = ROOT / ("requirements.lock" if kind == "runtime" else "requirements-dev.lock")
        for number in (1, 2):
            with tempfile.TemporaryDirectory(prefix="tbpo-dependencies-") as temporary:
                env = Path(temporary)
                venv.EnvBuilder(with_pip=True).create(env)
                python = env / ("Scripts/python.exe" if os.name == "nt" else "bin/python")
                run(
                    [str(python), "-m", "pip", "install", "--require-hashes", "-r", str(lock)],
                    args.output / f"{kind}-{number}-install.log",
                )
                run(
                    [str(python), "-m", "pip", "install", "--no-deps", *PROJECTS],
                    args.output / f"{kind}-{number}-projects.log",
                )
                run([str(python), "-m", "pip", "check"], args.output / f"{kind}-{number}-check.log")
                # Record the full environment, including tools. The comparison is within one kind.
                code = (
                    "import importlib.metadata as m,json; "
                    "print(json.dumps({d.metadata['Name'].lower():d.version "
                    "for d in m.distributions()},sort_keys=True))"
                )
                result = subprocess.run(
                    [str(python), "-c", code], check=True, capture_output=True, text=True
                )
                versions = json.loads(result.stdout)
                if previous is not None and versions != previous:
                    raise RuntimeError(f"Different versions in two clean {kind} environments")
                previous = versions
                (args.output / f"{kind}-{number}-versions.json").write_text(
                    json.dumps(versions, indent=2, sort_keys=True) + "\n"
                )
                warning_code = """
import json,warnings
with warnings.catch_warnings(record=True) as found:
 warnings.simplefilter('always')
 import httpx2
 from fastapi import FastAPI
 from starlette.testclient import TestClient
 app=FastAPI()
 @app.get('/probe')
 def probe(): return {'ok':True}
 with TestClient(app) as client:
  assert client.get('/probe').json()=={'ok':True}
 records=[{'category':w.category.__name__,'message':str(w.message),
           'source':w.filename,'line':w.lineno} for w in found]
 print(json.dumps(records))
 assert not found, 'Warnings found in clean HTTPX2/Starlette smoke check'
"""
                run(
                    [str(python), "-W", "always", "-c", warning_code],
                    args.output / f"{kind}-{number}-http-warnings.json",
                )
                print(
                    f"{kind} clean install {number}: {len(versions)} packages, "
                    "pip check and HTTP warnings passed",
                    flush=True,
                )
        manifests[kind] = previous
    (args.output / "summary.json").write_text(
        json.dumps(manifests, indent=2, sort_keys=True) + "\n"
    )


if __name__ == "__main__":
    main()
