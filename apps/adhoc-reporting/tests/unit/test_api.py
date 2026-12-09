import io
from types import SimpleNamespace

import pytest
from databricks.sdk.errors import NotFound
from fastapi.testclient import TestClient

from app import app
from server import datamodel, runs
from server.user import User, current_user

client = TestClient(app)

NAME_ROUTES = [
    ("GET", ""),
    ("PUT", ""),
    ("DELETE", ""),
    ("POST", "/check"),
    ("POST", "/preflight"),
    ("POST", "/grants"),
    ("POST", "/runs"),
    ("GET", "/runs"),
    ("GET", "/runs/1"),
    ("POST", "/runs/1/cancel"),
    ("GET", "/results"),
]


class Workspace:
    def download(self, path):
        raise NotFound(path)

    def get_status(self, path):
        raise NotFound(path)


def no_service_principal():
    raise AssertionError("the request reached the app's service principal")


@pytest.fixture
def signed_in(monkeypatch):
    monkeypatch.setattr(runs, "runner", no_service_principal)
    user = User("someone@example.com", SimpleNamespace(workspace=Workspace()), obo=True)
    app.dependency_overrides[current_user] = lambda: user
    yield
    app.dependency_overrides.clear()


def test_health():
    response = client.get("/api/meta/health")
    assert response.status_code == 200
    assert response.json()["impulse_version"]


def test_user_endpoints_require_forwarded_identity():
    assert client.get("/api/reports").status_code == 401
    assert client.get("/api/data/catalogs").status_code == 401


@pytest.mark.parametrize("name", ["%2E%2E", "%2E"])
@pytest.mark.parametrize(("method", "route"), NAME_ROUTES)
def test_report_routes_reject_names_that_are_paths(signed_in, method, route, name):
    response = client.request(method, f"/api/reports/{name}{route}")
    assert response.status_code == 422
    assert ["path", "name"] in [error["loc"] for error in response.json()["detail"]]


def test_report_routes_accept_report_names(signed_in):
    response = client.get("/api/reports/oil_temp_2")
    assert response.status_code == 404
    assert response.json()["error"]["code"] == "not_found"


class AppFiles:
    def __init__(self):
        self.files: dict[str, bytes] = {}

    def mkdirs(self, path):
        pass

    def upload(self, path, content, format=None, overwrite=False):
        self.files[path] = content.read()

    def download(self, path):
        if path not in self.files:
            raise NotFound(path)
        return io.BytesIO(self.files[path])


@pytest.fixture
def app_files(monkeypatch):
    files = AppFiles()
    monkeypatch.setattr(runs, "runner_identity", lambda: ("app-sp", "Impulse App"))
    monkeypatch.setattr(runs, "runner", lambda: SimpleNamespace(workspace=files))
    monkeypatch.setattr(datamodel, "_model_cache", None)
    user = User("someone@example.com", SimpleNamespace(workspace=Workspace()), obo=True)
    app.dependency_overrides[current_user] = lambda: user
    yield files.files
    app.dependency_overrides.clear()


def test_the_data_model_is_saved_through_the_app_into_its_own_folder(app_files):
    saved = client.put("/api/data/model", json={"yaml": "silver_schema: measurements\n"})
    assert saved.status_code == 200
    assert app_files == {"/Users/app-sp/Impulse/config.yaml": b"silver_schema: measurements\n"}
    shown = client.get("/api/data/model").json()
    assert (shown["yaml"], shown["path"], shown["exists"]) == ("silver_schema: measurements\n", "/Users/app-sp/Impulse/config.yaml", True)
    assert datamodel.load().silver_schema == "measurements"


def test_an_invalid_data_model_is_not_saved(app_files):
    response = client.put("/api/data/model", json={"yaml": "tables: ["})
    assert response.status_code == 400
    assert app_files == {}


def test_saving_the_data_model_requires_a_signed_in_user():
    assert client.put("/api/data/model", json={"yaml": ""}).status_code == 401
