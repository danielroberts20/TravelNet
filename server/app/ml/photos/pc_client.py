"""
ml/photos/pc_client.py
~~~~~~~~~~~~~~~~~~~~~~
Talk to Ollama on the GPU PC through SSH, so Ollama is never exposed on any network.

Ollama runs in a Docker container (`ollama-server`) inside WSL. Over the existing WSL SSH connection (compute/ssh.py)
we read the container's address with `docker inspect`, then open an SSH "direct-tcpip" channel to its port 11434 for
each request and speak HTTP over that channel. Nothing is published on the PC; the same connection also runs
`ollama ps` (is the model on the GPU?) and `docker restart ollama-server` (the fix when a boot left the GPU blocked).
"""

from __future__ import annotations

import http.client
import json
import logging
import time
from typing import Optional

logger = logging.getLogger(__name__)

CONTAINER = "ollama-server"
OLLAMA_PORT = 11434


class PcError(RuntimeError):
    pass


class OllamaOverSSH:
    def __init__(self, connect=None):
        from compute.ssh import get_ssh_client
        self._connect = connect or get_ssh_client
        self.client = None
        self.ip: Optional[str] = None

    def __enter__(self):
        self.client = self._connect()
        self.ip = self.container_ip()
        return self

    def __exit__(self, *exc):
        if self.client:
            self.client.close()

    # -- shell ---------------------------------------------------------------------------------------------------
    def run(self, command: str, timeout: float = 120) -> str:
        _, stdout, stderr = self.client.exec_command(command, timeout=timeout)
        out = stdout.read().decode(errors="replace")
        status = stdout.channel.recv_exit_status()
        if status != 0:
            raise PcError(f"{command.split()[0:3]} exited {status}: {stderr.read().decode(errors='replace')[:200]}")
        return out

    def container_ip(self) -> str:
        ip = self.run("docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' " + CONTAINER).strip()
        if not ip:
            raise PcError(f"{CONTAINER} has no address (is it running?)")
        return ip

    def ollama_ps(self) -> str:
        return self.run(f"docker exec {CONTAINER} ollama ps", timeout=30)

    def restart_ollama(self, wait_s: float = 90, sleep=time.sleep) -> None:
        self.run(f"docker restart {CONTAINER}", timeout=120)
        deadline = time.monotonic() + wait_s
        while time.monotonic() < deadline:
            try:
                self.run(f"docker exec {CONTAINER} ollama list", timeout=15)
                self.ip = self.container_ip()
                return
            except PcError:
                sleep(3)
        raise PcError(f"{CONTAINER} did not come back after a restart")

    # -- HTTP over an SSH channel ---------------------------------------------------------------------------------
    def post(self, path: str, body: dict, timeout: float = 600) -> dict:
        chan = self.client.get_transport().open_channel("direct-tcpip", (self.ip, OLLAMA_PORT), ("127.0.0.1", 0))
        chan.settimeout(timeout)
        conn = http.client.HTTPConnection(self.ip, OLLAMA_PORT, timeout=timeout)
        conn.sock = chan
        try:
            conn.request("POST", path, body=json.dumps(body), headers={"Content-Type": "application/json"})
            resp = conn.getresponse()
            data = resp.read()
            if resp.status != 200:
                raise PcError(f"Ollama {path} returned {resp.status}: {data[:200]!r}")
            return json.loads(data)
        finally:
            conn.close()
            chan.close()

    def chat(self, model: str, prompt: str, image_b64: Optional[str] = None, timeout: float = 600) -> str:
        message = {"role": "user", "content": prompt}
        if image_b64:
            message["images"] = [image_b64]
        body = {"model": model, "stream": False, "format": "json", "options": {"temperature": 0.2},
                "messages": [message]}
        return self.post("/api/chat", body, timeout=timeout)["message"]["content"]
