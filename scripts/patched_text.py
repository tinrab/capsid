"""Changes to the text of a program or a manifest that a suite doesn't own."""


def patched(text, replacements):
    """`text` with each key of `replacements`, which it has to contain, replaced."""
    for old, new in replacements.items():
        assert old in text, f"nothing to replace: {old!r}"
        text = text.replace(old, new)
    return text
