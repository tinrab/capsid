"""Functions that run in Capsid sandboxes, declared by an `App` or found by name."""

import functools
from collections.abc import Callable, Iterable, Iterator
from typing import TYPE_CHECKING, Any

from capsid import call
from capsid.call import Call, Target
from capsid.options import _deployed_name

if TYPE_CHECKING:
    from capsid.app import App
    from capsid.host import Cli
    from capsid.options import Options, Running


class Remote:
    """What can be called in sandboxes."""

    app: "App | None"
    keep: float | None
    _target: Target
    _cli: "Cli | None"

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


class Function(Remote):
    """A function whose calls run in sandboxes: `.remote`, `.spawn`, and `.map`."""

    __name__: str
    __qualname__: str

    def __init__(
        self,
        app: "App",
        function: Callable[..., Any],
        options: "Options",
        running: "Running",
        schedule: dict[str, Any] | None = None,
        keep: float | None = None,
    ) -> None:
        self.app: App | None = app
        self.function: Callable[..., Any] | None = function
        self.options: Options | None = options
        self.running: Running | None = running
        self.schedule = schedule
        self.keep = keep
        self._found: tuple[str, Cli | None] | None = None
        functools.update_wrapper(self, function)

    @classmethod
    def lookup(
        cls,
        app: str,
        name: str,
        *,
        keep: float | None = None,
        cli: "Cli | None" = None,
    ) -> "Function":
        """The function `name` that `app.deploy()` deployed, for any program to call.

        It sends no request, so a function that doesn't exist fails at the first call.
        """
        found = cls.__new__(cls)
        found.app = found.function = found.options = None
        found.running = found.schedule = None
        found.keep = keep
        found.__name__ = found.__qualname__ = name
        found._found = _deployed_name(app, name), cli
        return found

    def __call__(self, *args: Any, **kwargs: Any) -> Any:
        if self.function is None:
            raise TypeError(f"{self.__name__} is deployed code; call it with .remote()")
        return self.function(*args, **kwargs)

    @property
    def deployed_name(self) -> str:
        """The name that the cluster has for the function, as in `capsid function inspect`."""
        if self.app is None:
            return self._found[0]
        return self.app._deployed(self)

    @property
    def _target(self) -> Target:
        return Target(self.deployed_name)

    @property
    def _cli(self):
        if self.app is None:
            return self._found[1]
        # The sandbox imports the app's module, whose `Cli` is for the host.
        return None if call.in_sandbox() else self.app.cli
