"""Browsers in sandboxes, which an agent drives and a person can watch.

    import capsidpy

    with capsidpy.Browser.start("https://example.com") as browser:
        print(browser.run("return await page.title()").value)

`capsid browser build` makes the image that they run.
"""

import json
import uuid
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import Any, NamedTuple, Self

from capsidpy.errors import Conflict
from capsidpy.forward import Forward
from capsidpy.guest import _milliseconds
from capsidpy.host import Cli, cli_failure
from capsidpy.sandbox import START_TIMEOUT, Sandbox, _egress_flags

DEVTOOLS_PORT = 9222

# How long the CLI may take beside the code that it runs.
CLI_GRACE = 90


class BrowserResult(NamedTuple):
    """What code left behind, and the tab that was in front after it."""

    value: Any
    log: list[str]
    url: str
    title: str


class BrowserError(Conflict):
    """Code that failed in a browser; `result` has what it logged before."""

    def __init__(self, reason: str, result: BrowserResult) -> None:
        super().__init__(reason)
        self.result = result


class Browser(Sandbox):
    """A sandbox with a browser; use `Browser.start` or `Browser.attach`."""

    def __init__(self, cli: Cli, name: str, workdir: str | None = None) -> None:
        super().__init__(cli, name, workdir)
        self._devtools: Forward | None = None

    @classmethod
    def start(
        cls,
        url: str | None = None,
        *,
        name: str | None = None,
        profile: str | None = None,
        secrets: Mapping[str, str] | None = None,
        egress: str | None = None,
        egress_policy: str | None = None,
        allow_hosts: Iterable[str] = (),
        brokers: Mapping[str, str] | None = None,
        network: str | None = None,
        allow: Iterable[str] = (),
        window_size: tuple[int, int] | None = None,
        extensions: Iterable[str | Path] = (),
        timezone: str | None = None,
        language: str | None = None,
        record: bool = False,
        sleep_after: float = 600,
        page_cache: str = "auto",
        track_changes: bool = False,
        cpus: int = 2,
        memory_mib: int = 2048,
        memory_reserve_mib: int | None = None,
        writable_mib: int = 4096,
        image: str = "browser",
        runtime: str | None = None,
        cli: Cli | None = None,
    ) -> Self:
        """Start a browser at `url`, and wait until it takes commands.

        `profile` names a volume that keeps cookies, logins, and history,
        created if it's missing. `secrets` maps the names that `fill` takes to
        `SECRET@HOST`: a secret of the project, and the only host whose pages it
        is typed into. On the private `network`, it opens the `allow` services,
        each as `SERVICE:PORT`. Elsewhere it reaches the public internet, unless
        `egress`, `egress_policy`, or the `allow_hosts` and `brokers` of
        `Sandbox.create` say otherwise. `extensions` are directories here with
        unpacked Chromium extensions. `record` keeps videos
        of the screen in the sandbox's `/var/lib/recordings`. After `sleep_after`
        (seconds) idle the browser sleeps until its next use. `page_cache`,
        `track_changes`, and `memory_reserve_mib` are those of `Sandbox.create`,
        with a reserve of 1024 by default, or all of less. The `runtime` is
        Firecracker, or gVisor if no worker has KVM.
        """
        cli = cli or Cli.default()
        name = name or f"browser-{uuid.uuid4().hex[:12]}"
        command: list[object] = ["browser", "start", name]
        command += ["--image", image, "--cpus", cpus, "--memory-mib", memory_mib]
        command += ["--writable-mib", writable_mib]
        if memory_reserve_mib is not None:
            command += ["--memory-reserve-mib", memory_reserve_mib]
        if runtime is not None:
            command += ["--runtime", runtime]
        command += ["--sleep-after", f"{_milliseconds(sleep_after)}ms"]
        if page_cache != "auto":
            command += ["--page-cache", page_cache]
        if track_changes:
            command.append("--track-changes")
        command += _egress_flags(egress, allow_hosts, brokers)
        if egress_policy is not None:
            command += ["--egress-policy", egress_policy]
        if network is not None:
            command += ["--network", network]
        command += [flag for port in allow for flag in ("--allow-service", port)]
        if profile is not None:
            command += ["--profile", profile]
        for key, value in (secrets or {}).items():
            command += ["--secret", f"{key}={value}"]
        if window_size is not None:
            command += ["--window-size", "{}x{}".format(*window_size)]
        for extension in extensions:
            command += ["--extension", extension]
        if timezone is not None:
            command += ["--timezone", timezone]
        if language is not None:
            command += ["--language", language]
        if record:
            command.append("--record")
        if url is not None:
            command += ["--", url]
        cli.json(*command, timeout=START_TIMEOUT)
        return cls(cli, name)

    def __repr__(self) -> str:
        return f"Browser({self.name!r})"

    @property
    def cdp_url(self) -> str:
        """Where Playwright, Puppeteer, and browser-use connect to the browser.

        The address is on this machine, and stays the same until `disconnect`.
        """
        if self._devtools is None:
            self._devtools = self.forward(DEVTOOLS_PORT)
        return f"http://{self._devtools.address}"

    def disconnect(self) -> None:
        """Close the address of `cdp_url`, with the connections through it."""
        if self._devtools is not None:
            self._devtools.close()
            self._devtools = None

    def run(self, code: str, *, timeout: float = 60) -> BrowserResult:
        """Run Playwright code in the browser's sandbox, and return its result.

        The code is JavaScript with `page`, `context`, `browser`, `state`, and
        `console`, and may `await` and `return`. Code that throws, or takes
        longer than `timeout` (seconds), raises `BrowserError`.
        """
        answer = self._call("run", timeout, self.name, input=code.encode())
        error = answer.pop("error", None)
        result = BrowserResult(**answer)
        if error is not None:
            raise BrowserError(error, result)
        return result

    def _call(self, command, timeout, *arguments, input=None):
        # The command also prints an answer when it fails for what happened in
        # the browser.
        limit = f"{_milliseconds(timeout)}ms"
        ran = self.cli._run(
            ["browser", command, "--timeout", limit, "--", *arguments],
            timeout + CLI_GRACE,
            input=input,
            capture_output=True,
        )
        if not ran.stdout:
            raise cli_failure(ran.stderr.decode(errors="replace"), ran.returncode)
        return json.loads(ran.stdout)

    def ask(self, message: str, *, timeout: float = 300) -> bool:
        """Ask whoever has the browser's screen to do something, and wait for them.

        The message, of up to 500 characters, shows on the screen with a Done
        button. Returns whether someone clicked it within `timeout` (seconds, up
        to 600). A new question takes the place of one that still waits.
        """
        return self._call("ask", timeout, self.name, message)["done"]

    def fill(self, selector: str, secret: str) -> None:
        """Type a secret of `start` into the field that matches a Playwright selector.

        A field on another host than the secret's raises `Conflict`.
        """
        self.cli.json("browser", "fill", self.name, selector, secret)

    def screenshot(self, *, full_page: bool = False) -> bytes:
        """The page in front as a PNG; `full_page` also takes what is scrolled away."""
        path = f"/tmp/{uuid.uuid4().hex}.png"
        options = json.dumps({"path": path, "fullPage": full_page})
        self.run(f"await page.screenshot({options})")
        try:
            return self.fs.read(path)
        finally:
            self.fs.remove(path)

    def remove(self) -> None:
        """Stop the browser and remove its sandbox; its profile stays."""
        self.disconnect()
        super().remove()
