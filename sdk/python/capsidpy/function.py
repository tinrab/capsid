"""Functions that run in Capsid sandboxes, declared by an `App` or found by name."""

import functools
from collections.abc import Callable, Iterable, Iterator
from typing import TYPE_CHECKING, Any, Self

from capsidpy import call
from capsidpy.call import Call, Target
from capsidpy.host import Cli
from capsidpy.options import Options, Running, _deployed_name

if TYPE_CHECKING:
    from capsidpy.app import App


class Remote:
    """What can be called in sandboxes."""

    app: "App | None"
    keep: float | None
    _target: Target
    _cli: Cli | None

    @property
    def _shown(self) -> bool:
        """Whether someone watches this program, who should know why a call waits."""
        return self.app is not None and self.app._run is not None

    def remote(self, *args: Any, **kwargs: Any) -> Any:
        """Run one call in a sandbox, and return its value or raise its exception."""
        return call.remote(self._target, args, kwargs, self._cli, self._shown)

    def stream(self, *args: Any, **kwargs: Any) -> Iterator[Any]:
        """Run one call of a generator, and yield its parts as they come.

        The sandbox waits when this program takes the parts slowly. Leaving the
        loop early cancels the call.
        """
        return call.stream(self._target, args, kwargs, self._cli, self._shown)

    def spawn(self, *args: Any, **kwargs: Any) -> Call:
        """Start one call and return its `Call` without waiting for it.

        The result stays for `keep` seconds after the call ended, or a day.
        """
        return call.spawn(self._target, args, kwargs, self.keep, self._cli)

    def map(
        self,
        inputs: Iterable[Any],
        *,
        order: bool = True,
        return_exceptions: bool = False,
    ) -> Iterator[Any]:
        """Call the function once for each input, and yield the results.

        Results come in input order, or as calls end with `order=False`. The
        function's `max_sandboxes` says how many calls run at the same time.
        The first exception ends the map and cancels the calls that are left,
        unless `return_exceptions` yields exceptions as results.
        """
        return call.each(
            self._target, inputs, order, return_exceptions, self._cli, self._shown
        )


class Declared:
    """What an app declares, or what a lookup finds by its name in the cluster."""

    __name__: str
    __qualname__: str
    app: "App | None" = None
    options: Options | None = None
    running: Running | None = None
    schedule: dict[str, Any] | None = None
    keep: float | None = None
    # The cluster's name of what a lookup found, and the `Cli` it was given.
    _found: tuple[str, Cli | None] | None = None

    @classmethod
    def _find(cls, app: str, name: str, cli: Cli | None) -> Self:
        found = cls.__new__(cls)
        found.__name__ = found.__qualname__ = name
        found._found = _deployed_name(app, name), cli
        return found

    @property
    def deployed_name(self) -> str:
        """The name that the cluster has for it, as in `capsid function inspect`."""
        if self.app is None:
            return self._found[0]
        return self.app._deployed(self)

    @property
    def _cli(self) -> Cli | None:
        if self.app is None:
            return self._found[1]
        return None if self.app._in_sandbox else self.app.cli


class Function(Declared, Remote):
    """A function whose calls run in sandboxes: `.remote`, `.spawn`, and `.map`."""

    function: Callable[..., Any] | None = None

    def __init__(
        self,
        app: "App",
        function: Callable[..., Any],
        options: Options,
        running: Running,
        schedule: dict[str, Any] | None = None,
        keep: float | None = None,
    ) -> None:
        self.app = app
        self.function = function
        self.options = options
        self.running = running
        self.schedule = schedule
        self.keep = keep
        functools.update_wrapper(self, function)

    @classmethod
    def lookup(
        cls,
        app: str,
        name: str,
        *,
        keep: float | None = None,
        cli: Cli | None = None,
    ) -> Self:
        """The function `name` that `app.deploy()` deployed, for any program to call.

        It sends no request, so a function that doesn't exist fails at the first call.
        """
        found = cls._find(app, name, cli)
        found.keep = keep
        return found

    def __call__(self, *args: Any, **kwargs: Any) -> Any:
        if self.function is None:
            raise TypeError(f"{self.__name__} is deployed code; call it with .remote()")
        return self.function(*args, **kwargs)

    @property
    def _target(self) -> Target:
        return Target(self.deployed_name)
