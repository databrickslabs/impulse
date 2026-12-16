"""Chat models: Unity Gateway model services (catalog.schema.name) and legacy serving endpoints."""

import logging
import os

from databricks.sdk.errors import DatabricksError
from databricks.sdk.service.serving import EndpointStateReady

logger = logging.getLogger(__name__)

GATEWAY = "/ai-gateway/mlflow/v1"
CHAT_TASK = "llm/v1/chat"
DEFAULT = (
    "system.ai.claude-sonnet-5-5",
    "system.ai.claude-sonnet-5",
    "system.ai.claude-sonnet-4-6",
    "system.ai.claude-sonnet-4-5",
    "system.ai.gpt-5-5",
    "databricks-claude-sonnet-5-5",
    "databricks-claude-sonnet-5",
    "databricks-claude-sonnet-4-6",
    "databricks-claude-sonnet-4-5",
    "databricks-gpt-5-5",
    "databricks-gpt-5",
)


def preferred() -> tuple[str, ...]:
    configured = [name.strip() for name in os.environ.get("IMPULSE_MODELS", "").split(",") if name.strip()]
    return tuple(configured) or DEFAULT


def is_service(name: str) -> bool:
    return name.count(".") == 2


def chat(client, model: str, body: dict) -> dict:
    if is_service(model):
        return client.api_client.do("POST", f"{GATEWAY}/chat/completions", body={"model": model, **body})
    return client.api_client.do("POST", f"/serving-endpoints/{model}/invocations", body=body)


def services(client) -> list[str]:
    """Model services the user can query through Unity Gateway."""
    return [m["id"] for m in client.api_client.do("GET", f"{GATEWAY}/models").get("data", []) if m.get("id")]


def _ready(endpoint) -> bool:
    return bool(endpoint.state and endpoint.state.ready == EndpointStateReady.READY)


def first_available(client) -> str | None:
    try:
        found = set(services(client))
    except DatabricksError as e:
        logger.warning("Listing model services failed: %s", e)
        found = set()
    for name in preferred():
        if is_service(name):
            if name in found:
                return name
            continue
        try:
            if _ready(client.serving_endpoints.get(name)):
                return name
        except DatabricksError:
            continue
    return None


def check(client, name: str) -> None:
    """Raises DatabricksError or ValueError when the model can't be queried."""
    if is_service(name):
        if name not in services(client):
            raise ValueError("it isn't a model service you can query")
    else:
        client.serving_endpoints.get(name)


def listed(client) -> tuple[list[dict], str | None]:
    """Preferred model services the user can query, then the legacy chat endpoints, and the error of a source that failed.

    The Unity Gateway models list has no task, so only the model services named in preferred() are offered."""
    found, errors = [], []
    try:
        queryable = set(services(client))
        found += [{"name": name, "ready": True} for name in preferred() if is_service(name) and name in queryable]
    except DatabricksError as e:
        logger.warning("Listing model services failed: %s", e)
        errors.append(e)
    try:
        found += [{"name": e.name, "ready": _ready(e)} for e in client.serving_endpoints.list() if e.name and e.task == CHAT_TASK]
    except DatabricksError as e:
        logger.warning("Listing serving endpoints failed: %s", e)
        errors.append(e)
    if errors and not found:
        raise errors[0]
    rank = {name: i for i, name in enumerate(preferred())}
    ordered = sorted(found, key=lambda m: (rank.get(m["name"], len(rank)), not is_service(m["name"]), m["name"]))
    return ordered, str(errors[0]).split(" Config:")[0] if errors else None
