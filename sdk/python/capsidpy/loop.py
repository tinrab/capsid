"""The event loop of a sandbox."""

import threading


class Loop:
    """One event loop in a thread of its own, which every call of the sandbox shares.

    What an object keeps from one call, such as an async client, works in the next.
    """

    def __init__(self):
        self._loop = None
        self._lock = threading.Lock()

    def submit(self, coroutine):
        """Run a coroutine with the caller's context, and return its future."""
        import asyncio

        with self._lock:
            if self._loop is None:
                self._loop = asyncio.new_event_loop()
                threading.Thread(target=self._loop.run_forever, daemon=True).start()
        return asyncio.run_coroutine_threadsafe(coroutine, self._loop)
