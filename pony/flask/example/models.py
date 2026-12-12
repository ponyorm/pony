from datetime import datetime
from typing import TYPE_CHECKING

from flask_login import UserMixin

from pony.orm import Database, Optional, Required

db = Database()

if TYPE_CHECKING:
    from pony.orm.core import Entity
else:
    Entity = db.Entity


class User(Entity, UserMixin):
    login = Required(str, unique=True)
    password = Required(str)
    last_login = Optional(datetime)
