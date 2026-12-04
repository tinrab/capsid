"""Run one remote function call inside a sandbox: `python3 -m capsid.runner`.

The caller sets `CAPSID_FUNCTION` to `module:qualname` or `script.py:qualname`,
`CAPSID_PYTHON` to its own `major.minor`, and passes pickled `(args, kwargs)` in
`CAPSID_ARGUMENTS` (base64) or in the file `CAPSID_ARGUMENTS_FILE`. The runner
posts a JSON envelope through `/result` and exits 0 when the call returned.
"""

import base64
import importlib
import io
import json
import os
import pickle
import sys
import time
from pathlib import Path

from capsid import guest

# The script that defined a function is loaded under this name, so its
# `if __name__ == "__main__":` block, which usually starts the calls, stays off.
SCRIPT_MODULE = "__capsid_main__"
POST_ATTEMPTS = 40
POST_INTERVAL = 0.25


class _Unpickler(pickle.Unpickler):
    def __init__(self, data, script):
        super().__init__(io.BytesIO(data))
        self.script = script

    def find_class(self, module, name):
        if module == "__main__" and self.script is not None:
            module = SCRIPT_MODULE
        return super().find_class(module, name)


def _load(reference):
    location, _, qualname = reference.partition(":")
    script = None
    if location.endswith(".py"):
        from importlib import util

        spec = util.spec_from_file_location(SCRIPT_MODULE, Path(location))
        module = util.module_from_spec(spec)
        sys.modules[SCRIPT_MODULE] = module
        spec.loader.exec_module(module)
        script = module
    else:
        module = importlib.import_module(location)
    value = module
    for part in qualname.split("."):
        value = getattr(value, part)
    # `@app.function` wraps the callable; the runner calls what it wraps.
    return getattr(value, "function", value), script


def _arguments():
    encoded = os.environ.get("CAPSID_ARGUMENTS")
    if encoded is not None:
        return base64.b64decode(encoded)
    return Path(os.environ["CAPSID_ARGUMENTS_FILE"]).read_bytes()


def _failure(error):
    import traceback

    envelope = {
        "ok": False,
        "type": f"{type(error).__module__}.{type(error).__qualname__}",
        "message": str(error),
        "traceback": "".join(traceback.format_exception(error)),
        "exception": None,
    }
    try:
        envelope["exception"] = base64.b64encode(pickle.dumps(error)).decode()
    except Exception:  # noqa: BLE001 - an unpicklable exception still reports its text
        pass
    return envelope


def _post(envelope):
    data = json.dumps(envelope).encode()
    for attempt in range(POST_ATTEMPTS):
        try:
            guest.result(data)
            return
        except OSError:
            # The host binds the guest API shortly after the guest boots.
            if attempt == POST_ATTEMPTS - 1:
                raise
            time.sleep(POST_INTERVAL)


def serve():
    # A web endpoint runs its server until the sandbox stops; it takes no
    # arguments and posts no result.
    function, _ = _load(os.environ["CAPSID_FUNCTION"])
    function()
    return 0


def main():
    if os.environ.get("CAPSID_SERVE"):
        return serve()
    version = f"{sys.version_info.major}.{sys.version_info.minor}"
    expected = os.environ.get("CAPSID_PYTHON")
    if expected != version:
        _post(
            {
                "ok": False,
                "type": "capsid.VersionMismatch",
                "message": f"the caller runs Python {expected} and the image runs {version}; "
                "pickled arguments need the same minor version, so pick an image with "
                f"Python {expected}",
                "traceback": "",
                "exception": None,
            }
        )
        return 2

    try:
        function, script = _load(os.environ["CAPSID_FUNCTION"])
        args, kwargs = _Unpickler(_arguments(), script).load()
        value = function(*args, **kwargs)
        envelope = {
            "ok": True,
            "value": base64.b64encode(pickle.dumps(value)).decode(),
        }
    except BaseException as error:  # noqa: BLE001 - every failure goes back to the caller
        _post(_failure(error))
        return 1
    try:
        _post(envelope)
    except guest.CapsidError as error:
        # Usually the 1 MiB limit; the caller still learns why.
        _post(_failure(error))
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
