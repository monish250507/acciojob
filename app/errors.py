"""One consistent error format for every failure:
{"error": {"code", "message", "details", "request_id"}}"""
import uuid

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import ORJSONResponse
from starlette.exceptions import HTTPException as StarletteHTTPException


class AppError(Exception):
    def __init__(self, status: int, code: str, message: str, details: dict | None = None, headers: dict | None = None):
        self.status, self.code, self.message = status, code, message
        self.details, self.headers = details or {}, headers


def bad_request(code: str, message: str, **d): return AppError(400, code, message, d)
def unauthorized(message="Authentication required", code="UNAUTHORIZED"): return AppError(401, code, message)
def forbidden(message="You are not allowed to do this", code="FORBIDDEN"): return AppError(403, code, message)
def not_found(what="Resource", code="NOT_FOUND"): return AppError(404, code, f"{what} not found")
def conflict(code: str, message: str, **d): return AppError(409, code, message, d)


def _body(request: Request, code: str, message: str, details: dict | None = None) -> dict:
    rid = getattr(request.state, "request_id", None) or "-"
    return {"error": {"code": code, "message": message, "details": details or {}, "request_id": rid}}


def install_error_handlers(app: FastAPI) -> None:
    @app.middleware("http")
    async def request_id_mw(request: Request, call_next):
        request.state.request_id = request.headers.get("x-request-id") or uuid.uuid4().hex[:16]
        response = await call_next(request)
        response.headers["x-request-id"] = request.state.request_id
        return response

    @app.exception_handler(AppError)
    async def _app_error(request: Request, exc: AppError):
        return ORJSONResponse(_body(request, exc.code, exc.message, exc.details), status_code=exc.status, headers=exc.headers)

    @app.exception_handler(RequestValidationError)
    async def _validation(request: Request, exc: RequestValidationError):
        errs = [{"loc": [str(x) for x in e["loc"]], "msg": e["msg"], "type": e["type"]} for e in exc.errors()]
        return ORJSONResponse(_body(request, "VALIDATION_ERROR", "Request validation failed", {"errors": errs}), status_code=422)

    @app.exception_handler(StarletteHTTPException)
    async def _http(request: Request, exc: StarletteHTTPException):
        code = {404: "NOT_FOUND", 405: "METHOD_NOT_ALLOWED", 401: "UNAUTHORIZED", 403: "FORBIDDEN"}.get(exc.status_code, "HTTP_ERROR")
        return ORJSONResponse(_body(request, code, str(exc.detail)), status_code=exc.status_code, headers=getattr(exc, "headers", None))

    @app.exception_handler(Exception)
    async def _unhandled(request: Request, exc: Exception):
        return ORJSONResponse(_body(request, "INTERNAL_ERROR", "Internal server error"), status_code=500)
