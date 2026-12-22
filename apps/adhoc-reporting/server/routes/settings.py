from concurrent.futures import ThreadPoolExecutor

from databricks.sdk.errors import DatabricksError
from databricks.sdk.service.sql import State
from fastapi import APIRouter, Depends

from server import preferences
from server.agent import models
from server.agent.loop import default_model
from server.errors import ApiError
from server.preferences import Preferences
from server.settings import settings
from server.user import User, current_user

router = APIRouter(prefix="/api/settings")


def _message(e: DatabricksError) -> str:
    return str(e).split(" Config:")[0]


def _state(user: User) -> dict:
    return {**preferences.get(user).model_dump(), "default_warehouse_id": settings.warehouse_id, "default_model": default_model(user)}


@router.get("")
def get_settings(user: User = Depends(current_user)) -> dict:
    return _state(user)


@router.put("")
def put_settings(body: Preferences, user: User = Depends(current_user)) -> dict:
    if body.warehouse_id:
        try:
            user.client.warehouses.get(body.warehouse_id)
        except DatabricksError as e:
            raise ApiError(400, "invalid_warehouse", f"SQL warehouse {body.warehouse_id} is not available to you: {_message(e)}") from None
    if body.serving_endpoint and body.serving_endpoint not in models.services(user.client):
        if body.serving_endpoint != preferences.get(user).serving_endpoint:
            raise ApiError(400, "invalid_model", f"Model {body.serving_endpoint} is not available to you")
        # A saved model the user can no longer query: reset it instead of blocking other changes.
        body = body.model_copy(update={"serving_endpoint": ""})
    preferences.save(user, body)
    return _state(user)


def _warehouses(user: User) -> list[dict]:
    found = [w for w in user.client.warehouses.list() if w.id and w.state not in (State.DELETED, State.DELETING)]
    listed = [{"id": w.id, "name": w.name or w.id, "state": w.state.value if w.state else "", "size": w.cluster_size or ""} for w in found]
    return sorted(listed, key=lambda w: w["name"].lower())


def _listed(load, user: User) -> tuple[list[dict], str | None]:
    try:
        return load(user), None
    except DatabricksError as e:
        return [], _message(e)


def _chat_models(user: User) -> list[dict]:
    """Every model service the user can query; the built-in chat models first and marked preferred."""
    queryable = models.services(user.client)
    builtin = [name for name in models.DEFAULT if name in queryable]
    others = sorted(queryable - set(builtin), key=str.lower)
    return [{"name": name, "ready": True, "preferred": name in builtin} for name in builtin + others]


@router.get("/options")
def options(user: User = Depends(current_user)) -> dict:
    with ThreadPoolExecutor(max_workers=2) as pool:
        warehouses, chat = pool.submit(_listed, _warehouses, user), pool.submit(_listed, _chat_models, user)
        (found, warehouses_error), (chat_models, models_error) = warehouses.result(), chat.result()
    return {"warehouses": found, "models": chat_models, "warehouses_error": warehouses_error, "models_error": models_error}
