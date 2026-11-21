"""Local demo identity tokens; a real identity provider can replace this adapter."""

import base64
import hashlib
import hmac
import json
import time


def issue(user_id: str, secret: str, ttl=3600) -> str:
    payload = base64.urlsafe_b64encode(
        json.dumps({"sub": user_id, "exp": int(time.time()) + ttl}).encode()
    ).decode()
    return payload + "." + hmac.new(secret.encode(), payload.encode(), hashlib.sha256).hexdigest()


def verify(token: str, secret: str) -> str:
    payload, signature = token.split(".", 1)
    expected = hmac.new(secret.encode(), payload.encode(), hashlib.sha256).hexdigest()
    if not hmac.compare_digest(signature, expected):
        raise ValueError("invalid signature")
    claims = json.loads(base64.urlsafe_b64decode(payload))
    if claims["exp"] <= time.time() or not isinstance(claims["sub"], str) or not claims["sub"]:
        raise ValueError("expired or invalid token")
    return claims["sub"]
