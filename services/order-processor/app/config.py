import os


def get_env(name: str, default: str | None = None) -> str:
    value = os.getenv(name, default)
    if value is None:
        raise RuntimeError(f"Missing required environment variable: {name}")
    return value


def get_env_int(name: str, default: int) -> int:
    return int(get_env(name, str(default)))


def get_env_float(name: str, default: float) -> float:
    return float(get_env(name, str(default)))


def get_env_bool(name: str, default: bool = False) -> bool:
    raw = get_env(name, str(default)).lower()
    return raw in ("1", "true", "yes", "on")
