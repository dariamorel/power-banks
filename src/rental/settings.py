"""Deployment settings; business settings come from the config service."""

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    database_url: str = os.getenv(
        "DATABASE_URL", "postgresql://rental:rental@localhost:5432/rental"
    )
    rabbit_url: str = os.getenv("RABBIT_URL", "amqp://rental:rental@localhost:5672/")
    service_token: str = os.getenv("SERVICE_TOKEN", "local-development-only")
    timeout_seconds: float = float(os.getenv("HTTP_TIMEOUT_SECONDS", "2"))
    cache_capacity: int = int(os.getenv("TARIFF_CACHE_CAPACITY", "1024"))

    def source_url(self, name: str) -> str:
        ports = {"stations": 8101, "tariffs": 8102, "users": 8103, "config": 8104, "payments": 8105}
        return os.getenv(f"{name.upper()}_URL", f"http://localhost:{ports[name]}")
