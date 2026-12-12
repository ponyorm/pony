from __future__ import annotations

from typing import TYPE_CHECKING, ParamSpec, TypeVar

from bottle import HTTPError, HTTPResponse

from pony.orm.core import db_session

if TYPE_CHECKING:
    from collections.abc import Callable

    from bottle import Route

_P = ParamSpec("_P")
_T = TypeVar("_T")


def is_allowed_exception(e: BaseException) -> bool:
    return isinstance(e, HTTPResponse) and not isinstance(e, HTTPError)


class PonyPlugin:
    name = "pony"
    api = 2

    def apply(self, callback: Callable[_P, _T], route: Route) -> Callable[_P, _T]:
        return db_session(allowed_exceptions=is_allowed_exception)(callback)
