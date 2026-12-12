from __future__ import annotations

import importlib
from typing import TYPE_CHECKING, Any

from pony.orm import db_session

if TYPE_CHECKING:
    from types import ModuleType

    from flask import Flask

flask_lib: ModuleType = importlib.import_module("flask")
# Any, because the database session is stored as an attribute on the request
request: Any = getattr(flask_lib, "request", None)


def _enter_session() -> None:
    session = db_session()
    request.pony_session = session
    session.__enter__()


def _exit_session(exception: BaseException | None) -> None:
    session = getattr(request, "pony_session", None)
    if session is not None:
        session.__exit__(exc=exception)


class Pony:
    app: Flask | None

    def __init__(self, app: Flask | None = None) -> None:
        self.app = None
        if app is not None:
            self.init_app(app)

    def init_app(self, app: Flask) -> None:
        self.app = app
        self.app.before_request(_enter_session)
        self.app.teardown_request(_exit_session)
