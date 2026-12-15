"""Async HTTP client for the DolphinScheduler 3.4.x REST API."""

from __future__ import annotations

import asyncio
import json
import logging
import os
from typing import Any

import httpx

from . import __version__
from .config import Settings

logger = logging.getLogger(__name__)


class DolphinSchedulerError(Exception):
    """Raised when the API returns an error or cannot be reached."""

    def __init__(self, message: str, *, code: int | None = None, status: int | None = None):
        super().__init__(message)
        self.code = code
        self.status = status


def _clean(params: dict[str, Any] | None) -> dict[str, str] | None:
    """Drop None values and turn the rest into the strings Spring's @RequestParam expects."""
    if not params:
        return None
    cleaned: dict[str, str] = {}
    for key, value in params.items():
        if value is None:
            continue
        if isinstance(value, bool):
            cleaned[key] = "true" if value else "false"
        elif isinstance(value, (dict, list)):
            cleaned[key] = json.dumps(value, ensure_ascii=False)
        else:
            cleaned[key] = str(value)
    return cleaned


class DolphinSchedulerClient:
    """Thin wrapper around the DolphinScheduler REST API.

    Every endpoint answers with ``{"code": 0, "msg": "success", "data": ...}``;
    :meth:`request` returns ``data`` and raises :class:`DolphinSchedulerError`
    for any non-zero code.
    """

    def __init__(self, settings: Settings, *, transport: httpx.AsyncBaseTransport | None = None):
        self.settings = settings
        self._transport = transport
        self._client: httpx.AsyncClient | None = None
        self._session_id: str | None = None
        self._login_lock = asyncio.Lock()
        # name -> code caches; cleared when a lookup misses.
        self.project_codes: dict[str, int] = {}

    # ------------------------------------------------------------------ plumbing
    def _http(self) -> httpx.AsyncClient:
        if self._client is None:
            self._client = httpx.AsyncClient(
                base_url=self.settings.api_url + "/",
                timeout=self.settings.timeout,
                verify=self.settings.verify_ssl,
                transport=self._transport,
                headers={
                    "Accept": "application/json",
                    "User-Agent": f"dolphinscheduler-mcp/{__version__}",
                },
            )
        return self._client

    async def aclose(self) -> None:
        if self._client is not None:
            await self._client.aclose()
            self._client = None

    def _auth_headers(self) -> dict[str, str]:
        if self.settings.token:
            return {"token": self.settings.token}
        if self._session_id:
            return {"sessionId": self._session_id}
        return {}

    async def _login(self) -> None:
        s = self.settings
        if not (s.username and s.password):
            raise DolphinSchedulerError(
                "No credentials configured. Set DS_TOKEN (create one in the DolphinScheduler UI under "
                "Security -> Token Management), or DS_USERNAME and DS_PASSWORD."
            )
        try:
            resp = await self._http().post(
                "login", data={"userName": s.username, "userPassword": s.password}
            )
        except httpx.HTTPError as exc:
            raise DolphinSchedulerError(f"Cannot reach DolphinScheduler at {s.api_url}: {exc}") from exc
        body = self._parse_json(resp)
        if not isinstance(body, dict) or body.get("code") != 0:
            msg = body.get("msg") if isinstance(body, dict) else resp.text[:300]
            raise DolphinSchedulerError(f"Login failed for user {s.username!r}: {msg}")
        data = body.get("data") or {}
        session_id = data.get("sessionId") if isinstance(data, dict) else None
        session_id = session_id or resp.cookies.get("sessionId")
        if not session_id:
            raise DolphinSchedulerError("Login succeeded but no sessionId was returned")
        self._session_id = session_id
        logger.info("Logged in to DolphinScheduler as %s", s.username)

    @staticmethod
    def _parse_json(resp: httpx.Response) -> Any:
        try:
            return resp.json()
        except ValueError:
            return None

    async def request(
        self,
        method: str,
        path: str,
        params: dict[str, Any] | None = None,
        data: dict[str, Any] | None = None,
        *,
        raw: bool = False,
        upload: tuple[str, str] | None = None,
        timeout: float | None = None,
    ) -> Any:
        """Call ``method path`` and return the ``data`` field of the response.

        ``params`` go into the query string, ``data`` into an
        ``application/x-www-form-urlencoded`` body (what Spring @RequestParam reads).
        ``upload=(field, local_path)`` sends ``data`` plus that file as multipart/form-data.
        With ``raw=True`` the whole JSON envelope (or text for non-JSON) is returned.
        """
        timeout = timeout or self.settings.timeout
        method = method.upper()
        path = path.lstrip("/")
        if not self.settings.token and self._session_id is None:
            async with self._login_lock:
                if self._session_id is None:
                    await self._login()

        for attempt in (1, 2):
            # The file is reopened per attempt so a retry after re-login sends it again in full.
            handle = open(upload[1], "rb") if upload else None  # noqa: SIM115
            try:
                files = (
                    {upload[0]: (os.path.basename(upload[1]), handle, "application/octet-stream")}
                    if upload
                    else None
                )
                resp = await self._http().request(
                    method,
                    path,
                    params=_clean(params),
                    data=_clean(data),
                    files=files,
                    headers=self._auth_headers(),
                    timeout=timeout,
                )
            except httpx.TimeoutException as exc:
                raise DolphinSchedulerError(
                    f"Request {method} /{path} timed out after {timeout}s (DS_TIMEOUT)"
                ) from exc
            except httpx.HTTPError as exc:
                raise DolphinSchedulerError(
                    f"Cannot reach DolphinScheduler at {self.settings.api_url}: {exc}"
                ) from exc
            finally:
                if handle is not None:
                    handle.close()

            if resp.status_code == 401:
                # Session expired: log in again once when using username/password.
                if attempt == 1 and not self.settings.token and self.settings.username:
                    async with self._login_lock:
                        self._session_id = None
                        await self._login()
                    continue
                raise DolphinSchedulerError(
                    "401 Unauthorized: the token or session is invalid/expired, or the user is disabled. "
                    "Check DS_TOKEN (Security -> Token Management) or DS_USERNAME/DS_PASSWORD.",
                    status=401,
                )
            break

        body = self._parse_json(resp)
        if resp.status_code >= 400 and not (isinstance(body, dict) and "code" in body):
            detail = ""
            if isinstance(body, dict):
                detail = body.get("message") or body.get("error") or ""
            detail = detail or resp.text[:500]
            hint = ""
            if resp.status_code == 404:
                hint = (
                    " (check DS_API_URL; it should look like http://<host>:12345/dolphinscheduler)"
                )
            raise DolphinSchedulerError(
                f"HTTP {resp.status_code} for {method} /{path}: {detail}{hint}", status=resp.status_code
            )

        if raw:
            return body if body is not None else resp.text
        if not isinstance(body, dict) or "code" not in body:
            if body is None:
                return resp.text
            return body

        code = body.get("code")
        if code != 0:
            msg = body.get("msg") or "unknown error"
            raise DolphinSchedulerError(f"DolphinScheduler error {code}: {msg}", code=code, status=resp.status_code)
        return body.get("data")

    async def get(self, path: str, **params: Any) -> Any:
        return await self.request("GET", path, params=params)

    async def post(self, path: str, **data: Any) -> Any:
        return await self.request("POST", path, data=data)

    async def put(self, path: str, **data: Any) -> Any:
        return await self.request("PUT", path, data=data)

    async def delete(self, path: str, **params: Any) -> Any:
        return await self.request("DELETE", path, params=params)

    # ------------------------------------------------------------------ resolution helpers
    async def resolve_project(self, project: str | int | None) -> int:
        """Accept a project code or a project name and return the project code."""
        if project is None or str(project).strip() == "":
            project = self.settings.default_project
        if project is None or str(project).strip() == "":
            raise DolphinSchedulerError(
                "No project given. Pass `project` (name or code) or set DS_DEFAULT_PROJECT."
            )
        key = str(project).strip()
        if key in self.project_codes:
            return self.project_codes[key]

        if key.isdigit():
            try:
                detail = await self.get(f"projects/{key}")
                if isinstance(detail, dict) and detail.get("code"):
                    self.project_codes[key] = int(detail["code"])
                    return int(detail["code"])
            except DolphinSchedulerError:
                pass  # maybe it's a project whose *name* is numeric

        projects = await self.get("projects/list") or []
        for p in projects:
            if p.get("name") == key:
                self.project_codes[key] = int(p["code"])
                return int(p["code"])
        lowered = [p for p in projects if str(p.get("name", "")).lower() == key.lower()]
        if len(lowered) == 1:
            self.project_codes[key] = int(lowered[0]["code"])
            return int(lowered[0]["code"])
        names = ", ".join(str(p.get("name")) for p in projects[:30])
        raise DolphinSchedulerError(
            f"Project {key!r} not found (or no permission). Visible projects: {names or 'none'}"
        )

    async def resolve_workflow(self, project_code: int, workflow: str | int) -> int:
        """Accept a workflow definition code or name and return the code."""
        key = str(workflow).strip()
        if not key:
            raise DolphinSchedulerError("`workflow` (name or code) is required")
        if key.isdigit() and len(key) >= 8:
            return int(key)
        try:
            dag = await self.get(
                f"projects/{project_code}/workflow-definition/query-by-name", name=key
            )
        except DolphinSchedulerError as exc:
            if key.isdigit():
                return int(key)
            raise DolphinSchedulerError(
                f"Workflow {key!r} not found in project {project_code}: {exc}"
            ) from exc
        definition = (dag or {}).get("workflowDefinition") or {}
        if not definition.get("code"):
            raise DolphinSchedulerError(f"Workflow {key!r} not found in project {project_code}")
        return int(definition["code"])

    async def get_dag(self, project_code: int, workflow_code: int) -> dict[str, Any]:
        return await self.get(f"projects/{project_code}/workflow-definition/{workflow_code}") or {}

    async def gen_task_codes(self, project_code: int, count: int) -> list[int]:
        if count <= 0:
            return []
        codes = await self.get(
            f"projects/{project_code}/task-definition/gen-task-codes", genNum=count
        )
        return [int(c) for c in codes or []]
