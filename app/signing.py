"""Load the API key ring at startup or initialize the local Compose secret volume."""
import base64
import json
import os
import secrets
import tempfile
from pathlib import Path

import jwt

DEFAULT_PATH = "/run/fulfillment-keys/jwt.json"
WEBHOOK_PATH = "/run/fulfillment-keys/webhook.key"


class KeyRing:
    def __init__(self, data):
        self.active = data["active"]
        self.keys = {kid: base64.b64decode(value, validate=True) for kid, value in data["keys"].items()}
        if self.active not in self.keys or any(len(secret) < 32 for secret in self.keys.values()):
            raise ValueError("Invalid JWT key ring")

    @classmethod
    def load(cls):
        if "JWT_KEYRING" in os.environ:
            return cls(json.loads(os.environ["JWT_KEYRING"]))
        path = Path(os.environ.get("JWT_KEYRING_FILE", DEFAULT_PATH))
        return cls(json.loads(path.read_text()))

    def encode(self, claims):
        return jwt.encode(claims, self.keys[self.active], algorithm="HS256", headers={"kid": self.active})

    def decode(self, token):
        kid = jwt.get_unverified_header(token).get("kid")
        if not isinstance(kid, str) or kid not in self.keys:
            raise jwt.InvalidTokenError("Unknown signing key")
        return jwt.decode(token, self.keys[kid], algorithms=["HS256"], issuer="fulfillment-api",
                          audience="fulfillment", options={"require": ["sub", "iat", "exp"]})


def initialize_file(path, contents):
    if path.exists():
        return
    with tempfile.NamedTemporaryFile(dir=path.parent, mode="w") as f:
        f.write(contents)
        f.flush()
        try:
            os.link(f.name, path)
        except FileExistsError:
            pass


def initialize():
    data = {"active": "local-1", "keys": {"local-1": base64.b64encode(secrets.token_bytes(32)).decode()}}
    initialize_file(Path(DEFAULT_PATH), json.dumps(data))
    initialize_file(Path(WEBHOOK_PATH), secrets.token_hex(32))


if __name__ == "__main__":
    initialize()
