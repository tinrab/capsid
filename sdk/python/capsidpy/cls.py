"""Classes whose objects live in sandboxes, such as one that holds a model.

@app.cls(gpu="a10g-24gb")
class Model:
    size: str = capsidpy.parameter(default="7b")

    @capsidpy.enter
    def load(self):
        self.model = load_model(self.size)

    @capsidpy.method
    def generate(self, prompt):
        return self.model(prompt)

Model(size="13b").generate.remote("Hello")
"""

import functools
import os
from collections.abc import Callable
from typing import TYPE_CHECKING, Any, Self

from capsidpy.call import Target
from capsidpy.function import Declared, Remote
from capsidpy.host import Cli
from capsidpy.options import Options, Running

if TYPE_CHECKING:
    from capsidpy.app import App

ROLE = "__capsid_role__"
TYPES: dict[Any, Callable[[str], Any]] = {
    str: str,
    int: int,
    float: float,
    bool: lambda text: text == "true",
}


class Parameter:
    def __init__(self, default: Any) -> None:
        self.default = default


_REQUIRED = object()


def parameter(*, default: Any = _REQUIRED) -> Any:
    """A value that each object is made with: a `str`, `int`, `float`, or `bool`.

    Every set of values has sandboxes of its own.
    """
    return Parameter(default)


def _marks(role):
    def mark(function):
        setattr(function, ROLE, role)
        return function

    return mark


def enter(function: Any = None, *, after_snapshot: bool = False) -> Any:
    """Runs in a new sandbox before its first call, such as to load a model.

    With `snapshot=True`, most sandboxes start from a copy of the first one, as
    it was after its `enter` functions. `@capsidpy.enter(after_snapshot=True)` is
    for what each needs of its own, such as a connection to a database.
    """
    mark = _marks("enter_after_snapshot" if after_snapshot else "enter")
    return mark if function is None else mark(function)


exit = _marks("exit")
exit.__doc__ = "Runs before the sandbox ends, within its `stop_grace`."
method = _marks("method")
method.__doc__ = "Can be called from elsewhere, with `.remote`, `.spawn`, and `.map`."


def members(cls: type, role: str) -> list[str]:
    """The names of a class's functions with a role, in the order they were written."""
    names: dict[str, None] = {}
    for base in reversed(cls.__mro__):
        for name, value in vars(base).items():
            if getattr(value, ROLE, None) == role:
                names[name] = None
    return list(names)


def parameters(cls: type) -> dict[str, tuple[Any, Any]]:
    """The type and the default of each parameter."""
    import typing

    hints = typing.get_type_hints(cls)
    found = {}
    for base in reversed(cls.__mro__):
        for name, value in vars(base).items():
            if isinstance(value, Parameter):
                kind = hints.get(name, str)
                if kind not in TYPES:
                    raise TypeError(
                        f"the parameter {name} is a {kind}; use str, int, float, or bool"
                    )
                found[name] = kind, value.default
    return found


def encode(value: Any) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    return str(value)


def create(cls: type, given: dict[str, str]) -> Any:
    """An object of the class in its sandbox, before its `enter` functions ran."""
    made = cls()
    for name, (kind, default) in parameters(cls).items():
        if name in given:
            setattr(made, name, TYPES[kind](given[name]))
        elif default is _REQUIRED:
            raise TypeError(f"{cls.__name__} needs the parameter {name}")
        else:
            setattr(made, name, default)
    return made


class Method(Remote):
    """A method of a class that runs in sandboxes."""

    def __init__(self, owner: "Class", name: str, given: dict[str, str]) -> None:
        self._owner = owner
        self._given = given
        self.__name__ = name
        self.keep = owner.keep
        self.app = owner.app

    @property
    def _target(self) -> Target:
        return Target(self._owner.deployed_name, self.__name__, self._given)

    @property
    def _cli(self) -> Cli | None:
        return self._owner._cli


class Object:
    """Stands for an object in a sandbox; its methods have `.remote`."""

    def __init__(self, owner: "Class", given: dict[str, str]) -> None:
        self._owner = owner
        self._given = given

    def __getattr__(self, name: str) -> Method:
        known = self._owner.methods
        if name.startswith("_") or (known is not None and name not in known):
            raise AttributeError(
                f"{self._owner.__name__} has no method {name}; mark it with @capsidpy.method"
            )
        return Method(self._owner, name, self._given)


class Class(Declared):
    """A class declared with `@app.cls`, or found with `Class.lookup`."""

    function: type | None = None
    methods: list[str] | None = None
    parameters: dict[str, tuple[Any, Any]] | None = None

    def __init__(
        self,
        app: "App",
        cls: type,
        options: Options,
        running: Running,
        keep: float | None,
    ) -> None:
        self.app = app
        self.function = cls
        self.options = options
        self.running = running
        self.keep = keep
        self.methods = members(cls, "method")
        if not self.methods:
            raise TypeError(f"{cls.__name__} has no method with @capsidpy.method")
        self.parameters = parameters(cls)
        functools.update_wrapper(self, cls, updated=())

    @classmethod
    def lookup(cls, app: str, name: str, *, cli: Cli | None = None) -> Self:
        """The class `name` that `app.deploy()` deployed, for any program to call."""
        return cls._find(app, name, cli)

    def __call__(self, **given: Any) -> Object:
        if self.parameters is not None:
            for name in given:
                if name not in self.parameters:
                    raise TypeError(f"{self.__name__} has no parameter {name}")
            for name, (_, default) in self.parameters.items():
                if default is _REQUIRED and name not in given:
                    raise TypeError(f"{self.__name__} needs the parameter {name}")
                # A default that is spelled out means the same sandboxes.
                if name in given and given[name] == default:
                    del given[name]
        return Object(self, {name: encode(value) for name, value in given.items()})


def given() -> dict[str, str]:
    """The parameters of this sandbox."""
    import json

    return json.loads(os.environ.get("CAPSID_PARAMETERS", "{}"))
