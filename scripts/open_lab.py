"""Open a private lab in a dedicated macOS Chrome profile, through local SSH forwarding."""

import argparse
import base64
import hashlib
import json
import re
import subprocess
import tempfile
import time
from pathlib import Path

PORT = 8911
CHROME = "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("alias", help="SSH config alias")
    parser.add_argument("home", help="Private directory on the server, relative to your home")
    parser.add_argument(
        "--copy-token", action="store_true", help="Replace the Mac clipboard with the login token"
    )
    args = parser.parse_args()
    if (
        not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_.-]*", args.alias)
        or not re.fullmatch(r"[a-zA-Z0-9_][a-zA-Z0-9_./-]*", args.home)
        or ".." in args.home.split("/")
    ):
        parser.error("invalid SSH alias or directory")
    ssh = ["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=10"]

    options = subprocess.check_output([*ssh, "-G", args.alias], text=True)
    loopback = "[::1]" if "addressfamily inet6" in options.splitlines() else "127.0.0.1"

    def remote(name):
        return subprocess.check_output([*ssh, args.alias, "cat " + args.home + "/" + name])

    host = json.loads(remote("config.json"))["host"]
    if not re.fullmatch(r"[a-z0-9-]+(?:\.[a-z0-9-]+)+", host):
        parser.error("invalid host")
    cert = remote("cert.pem")
    pub = subprocess.check_output(["openssl", "x509", "-pubkey", "-noout"], input=cert)
    der = subprocess.check_output(["openssl", "pkey", "-pubin", "-outform", "DER"], input=pub)
    pin = base64.b64encode(hashlib.sha256(der).digest()).decode()
    url = f"https://{host}:{PORT}/"
    with tempfile.TemporaryDirectory(prefix="agent-lab-") as tmp:
        ca = Path(tmp) / "cert.pem"
        ca.write_bytes(cert)
        tunnel = subprocess.Popen(
            [
                *ssh,
                "-N",
                "-o",
                "ExitOnForwardFailure=yes",
                "-o",
                "ServerAliveInterval=30",
                "-L",
                f"{loopback}:{PORT}:127.0.0.1:{PORT}",
                args.alias,
            ]
        )
        try:
            for _ in range(30):
                if tunnel.poll() is not None:
                    raise SystemExit("SSH forwarding failed. Check access and local port.")
                result = subprocess.run(
                    [
                        "curl",
                        "--fail",
                        "--silent",
                        "--max-time",
                        "2",
                        "--noproxy",
                        "*",
                        "--resolve",
                        f"{host}:{PORT}:{loopback}",
                        "--cacert",
                        str(ca),
                        url,
                    ],
                    stdout=subprocess.DEVNULL,
                )
                if result.returncode == 0:
                    break
                time.sleep(0.35)
            else:
                raise SystemExit("Lab unavailable or certificate invalid")
            if args.copy_token:
                subprocess.run(["pbcopy"], input=remote("token"), check=True)
                print("访问令牌已复制。请在专用窗口粘贴，登录后清空剪贴板。")
            print(url, "关闭专用窗口后结束 SSH 转发。")
            subprocess.run(
                [
                    CHROME,
                    "--user-data-dir=" + tmp + "/profile",
                    "--no-first-run",
                    "--no-default-browser-check",
                    "--no-proxy-server",
                    "--host-resolver-rules=MAP " + host + " " + loopback + ", MAP * ~NOTFOUND",
                    "--ignore-certificate-errors-spki-list=" + pin,
                    "--app=" + url,
                ],
                check=True,
            )
        finally:
            tunnel.terminate()
            tunnel.wait(timeout=10)


if __name__ == "__main__":
    main()
