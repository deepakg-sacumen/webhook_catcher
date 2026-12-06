"""
Webhook test sender.

Examples:
  export GITHUB_WEBHOOK_SECRET='same-secret-as-listener'
  python sender.py --provider github --url http://127.0.0.1:8000/webhooks/github

  # Send the same delivery twice (tests idempotency)
  python sender.py --provider github --duplicate

  # Change one byte AFTER signing (tests raw-body signature rejection)
  python sender.py --provider github --tamper

  # GitLab shared-token adapter
  export GITLAB_WEBHOOK_SECRET='same-token-as-listener'
  python sender.py --provider gitlab

The sender signs the exact bytes it sends. Do not JSON-normalize the body
between signing and sending.
"""
from __future__ import annotations

import argparse
import hashlib
import hmac
import json
import os
import sys
import uuid
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen


DEFAULT_PAYLOAD = {
    "action": "opened",
    "repository": {"full_name": "acme/example"},
    "sender": {"login": "webhook-test-sender"},
}


def build_body(payload_text: str | None) -> bytes:
    if payload_text is None:
        obj = DEFAULT_PAYLOAD
    else:
        try:
            obj = json.loads(payload_text)
        except json.JSONDecodeError as exc:
            raise SystemExit(f"--payload must be valid JSON: {exc}")
    # Compact encoding is intentional: these exact bytes are signed and sent.
    return json.dumps(obj, separators=(",", ":"), ensure_ascii=False).encode("utf-8")


def build_request(provider: str, url: str, secret: str, delivery_id: str,
                  body: bytes, tamper: bool = False) -> Request:
    provider = provider.lower()
    headers = {"Content-Type": "application/json", "User-Agent": "webhook-test-sender/1.0"}

    if provider == "gitlab":
        headers["X-Gitlab-Token"] = secret
        headers["X-Gitlab-Event-UUID"] = delivery_id
    else:
        signature = hmac.new(secret.encode("utf-8"), body, hashlib.sha256).hexdigest()
        signature_header = "sha256=" + signature
        if provider == "github":
            headers["X-Hub-Signature-256"] = signature_header
            headers["X-GitHub-Delivery"] = delivery_id
        else:
            headers["X-Signature-256"] = signature_header
            headers["X-Delivery-ID"] = delivery_id

    outgoing_body = body
    if tamper:
        if not outgoing_body:
            outgoing_body = b"x"
        else:
            # Flip one byte while deliberately keeping the original signature.
            changed = bytearray(outgoing_body)
            changed[0] = changed[0] ^ 1
            outgoing_body = bytes(changed)

    return Request(url, data=outgoing_body, headers=headers, method="POST")


def send_one(request: Request, timeout: float) -> tuple[int, str]:
    try:
        with urlopen(request, timeout=timeout) as response:
            return response.status, response.read().decode("utf-8", errors="replace")
    except HTTPError as exc:
        return exc.code, exc.read().decode("utf-8", errors="replace")
    except URLError as exc:
        raise SystemExit(f"Could not reach listener: {exc.reason}") from exc


def main() -> int:
    parser = argparse.ArgumentParser(description="Send a signed test webhook.")
    parser.add_argument("--provider", choices=("github", "gitlab", "generic"), default="github")
    parser.add_argument("--url", default=None, help="Listener URL; defaults to localhost:8000")
    parser.add_argument("--secret", default=None, help="Secret override; env var is preferred")
    parser.add_argument("--delivery-id", default=None, help="Stable ID; generated if omitted")
    parser.add_argument("--payload", default=None, help="JSON string; default demo payload is used")
    parser.add_argument("--duplicate", action="store_true", help="Send twice with the same delivery ID")
    parser.add_argument("--tamper", action="store_true", help="Alter one body byte after signing")
    parser.add_argument("--timeout", type=float, default=10.0)
    args = parser.parse_args()

    provider = args.provider.lower()
    if args.secret:
        secret = args.secret
    elif provider == "gitlab":
        secret = os.getenv("GITLAB_WEBHOOK_SECRET", "")
    elif provider == "github":
        secret = os.getenv("GITHUB_WEBHOOK_SECRET", "")
    else:
        secret = os.getenv("GENERIC_WEBHOOK_SECRET", "")

    if not secret:
        env_name = "GITLAB_WEBHOOK_SECRET" if provider == "gitlab" else (
            "GITHUB_WEBHOOK_SECRET" if provider == "github" else "GENERIC_WEBHOOK_SECRET"
        )
        parser.error(f"Missing secret. Set {env_name} or pass --secret.")

    url = args.url or f"http://127.0.0.1:8000/webhooks/{provider}"
    delivery_id = args.delivery_id or str(uuid.uuid4())
    body = build_body(args.payload)

    sends = 2 if args.duplicate else 1
    exit_code = 0
    for index in range(sends):
        request = build_request(
            provider, url, secret, delivery_id, body, tamper=args.tamper
        )
        status, response_body = send_one(request, args.timeout)
        print(f"Send {index + 1}/{sends}: HTTP {status}")
        print(response_body)
        if status >= 400:
            exit_code = 1
    return exit_code


if __name__ == "__main__":
    sys.exit(main())
