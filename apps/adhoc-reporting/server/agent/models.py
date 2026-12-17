"""Chat models: Unity Gateway model services (catalog.schema.name)."""

import os

GATEWAY = "/ai-gateway/mlflow/v1"
DEFAULT = (
    "system.ai.claude-sonnet-5-5",
    "system.ai.claude-sonnet-5",
    "system.ai.claude-sonnet-4-6",
    "system.ai.claude-sonnet-4-5",
    "system.ai.gpt-5-5",
)


def preferred() -> tuple[str, ...]:
    configured = [name.strip() for name in os.environ.get("IMPULSE_MODELS", "").split(",") if name.strip()]
    return tuple(configured) or DEFAULT


def chat(client, model: str, body: dict) -> dict:
    return client.api_client.do("POST", f"{GATEWAY}/chat/completions", body={"model": model, **body})


def services(client) -> set[str]:
    """Model services the user can query: Unity Gateway lists only those the user has EXECUTE on."""
    return {m["id"] for m in client.api_client.do("GET", f"{GATEWAY}/models").get("data", []) if m.get("id")}


def listed(client) -> list[str]:
    """The preferred model services the user can query, in preferred order.

    The Unity Gateway models list has no task, so only the model services named in preferred() are offered."""
    queryable = services(client)
    return [name for name in preferred() if name in queryable]
