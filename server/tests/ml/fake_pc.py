"""A stand-in for the GPU PC: commands run in a local shell with a home folder of their own, a `docker` that runs
train_entry.py directly, and an MLflow helper that keeps its runs in a JSON file."""
import io
import os
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

REPO = Path(__file__).resolve().parents[3]

DOCKER = f"""#!/bin/bash
echo "$@" >> "$HOME/docker.log"
case "$1" in
  image) [ -f "$HOME/built" ] ;;
  build) cp -r "${{@: -1}}" "$HOME/image" && touch "$HOME/built" ;;
  run)
    [ -f "$HOME/run_fails" ] && exit 137
    for a in "$@"; do case "$a" in *:/job:ro) job="${{a%:/job:ro}}" ;; esac; done
    env -u PYTHONPATH "{sys.executable}" "$HOME/image/train_entry.py" "$job" ;;
esac
"""

MLFLOW = """import json, os, sys, uuid
from pathlib import Path
home = Path(os.environ["HOME"]); store = home / "runs.json"
if (home / "mlflow_fails").exists(): sys.exit("broken on purpose")
runs = json.loads(store.read_text()) if store.exists() else []
if sys.argv[1] == "log":
    d = Path(sys.argv[2]); job = json.loads((d / "job.json").read_text()); r = json.loads((d / "out/result.json").read_text())
    runs.append({"experiment": job["model"], "run_id": uuid.uuid4().hex, "name": "x", "start_time": 1, "end_time": 2000,
                 "status": "FAILED" if r.get("error") else "FINISHED", "tags": {"travelnet.job": "true"},
                 "params": {"version": str(job["version"]), **job["settings"]}, "metrics": r.get("scores", {}), "sent": r})
    store.write_text(json.dumps(runs)); print(runs[-1]["run_id"])
else:
    print(json.dumps(runs))
"""


class FakePc:
    """Pass `connect` to PcShell. `commands` is what was run."""

    def __init__(self, home: Path):
        self.home, self.commands = home, []
        bin_dir = home / "bin"
        venv = home / "services" / ".venv" / "bin"
        for folder in (bin_dir, venv, home / "services" / "mlflow"):
            folder.mkdir(parents=True)
        for name, text in (("docker", DOCKER), ("timeout", '#!/bin/bash\nshift 3\nexec "$@"\n')):
            (bin_dir / name).write_text(text)
            (bin_dir / name).chmod(0o755)
        (venv / "python").write_text(f'#!/bin/bash\nexec "{sys.executable}" "$@"\n')
        (venv / "python").chmod(0o755)
        (home / "services" / "mlflow" / "mlflow_runs.py").write_text(MLFLOW)

    def connect(self):
        return SimpleNamespace(exec_command=self.exec_command, close=lambda: None)

    def exec_command(self, command, timeout=None):
        self.commands.append(command)
        env = {**os.environ, "HOME": str(self.home), "PATH": f"{self.home / 'bin'}:{os.environ['PATH']}"}
        sent, done = io.BytesIO(), {}

        def result():
            if not done:
                done["r"] = subprocess.run(["bash", "-c", command], input=sent.getvalue(), capture_output=True, env=env)
            return done["r"]

        stdin = SimpleNamespace(write=sent.write, channel=SimpleNamespace(shutdown_write=lambda: None))
        stdout = SimpleNamespace(read=lambda: result().stdout,
                                 channel=SimpleNamespace(recv_exit_status=lambda: result().returncode))
        return stdin, stdout, SimpleNamespace(read=lambda: result().stderr)

    def leftovers(self) -> list:
        return list((self.home / "services" / "ml" / "jobs").glob("*"))
