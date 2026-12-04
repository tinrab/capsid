"""A cron schedule a function runs on."""


class Schedule:
    def __init__(self, pattern, timezone, concurrency):
        if concurrency not in ("skip", "queue", "replace"):
            raise ValueError("concurrency takes 'skip', 'queue', or 'replace'")
        self.pattern = pattern
        self.timezone = timezone
        self.concurrency = concurrency
