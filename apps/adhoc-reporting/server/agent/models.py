"""Chat models: Unity Gateway model services (catalog.schema.name)."""

GATEWAY = "/ai-gateway/mlflow/v1"
DEFAULT = (
    "system.ai.claude-sonnet-5-5",
    "system.ai.claude-sonnet-5",
    "system.ai.claude-sonnet-4-6",
    "system.ai.claude-sonnet-4-5",
    "system.ai.gpt-5-5",
)


def chat(client, model: str, body: dict) -> dict:
    return client.api_client.do("POST", f"{GATEWAY}/chat/completions", body={"model": model, **body})


def services(client) -> set[str]:
    """Model services the user can query: Unity Gateway lists only those the user has EXECUTE on."""
    return {m["id"] for m in client.api_client.do("GET", f"{GATEWAY}/models").get("data", []) if m.get("id")}


def listed(client) -> list[str]:
    """The built-in model services the user can query, in preferred order.

    The Unity Gateway models list has no task, so Settings offers these and takes any other model service by name."""
    queryable = services(client)
    return [name for name in DEFAULT if name in queryable]
