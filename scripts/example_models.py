"""The public models that the examples use, pinned by revision and digest."""

import shutil
import urllib.request

from guest_images import digest

SHARED = {
    "modules.json": "a68dcbed0429dcdd5bfdca92b0b03cc30d09122c0a3fcf4758787d4b244e45b2",
    "special_tokens_map.json": "a9e8fb6f99fb0b8803f0e6942fdf4d95d6645204620b67dc3310a1024bcbac59",
    "tokenizer.json": "e67e803f624fb4d67dea1c730d06e1067e1b14d830e2c2202569e3ef0f70bb50",
    "tokenizer_config.json": "6725995e3ab3039857ff5bd99178a7cdf42863abb04449e7bb31feb1f55fe567",
}

# By directory: the repository on Hugging Face, its revision, and its files.
MODELS = {
    "smollm2": (
        "HuggingFaceTB/SmolLM2-360M-Instruct-GGUF",
        "593b5a2e04c8f3e4ee880263f93e0bd2901ad47f",
        {
            "smollm2-360m-instruct-q8_0.gguf": "48ab3034d0dd401fbc721eb1df3217902fee7dab9078992d66431f09b7750201"
        },
    ),
    "potion/small": (
        "minishlab/potion-base-2M",
        "389b9f64be5aa4ae7a6bc6fe95ef20ce485ae5da",
        {
            "config.json": "b2a89173391ca774c2d7323090a993a9a1553faa5b40eb37bb7cec6685fbea47",
            "model.safetensors": "f95ffde02ad06f63ae38eb9d400038cd5ccaf8411ec3cb650c6025113f96cbb8",
            **SHARED,
        },
    ),
    "potion/large": (
        "minishlab/potion-base-8M",
        "bf8b056651a2c21b8d2565580b8569da283cab23",
        {
            "config.json": "2a6ac0e9aaa356a68a5688070db78fc3a464fefe85d2f06a1905ce3718687553",
            "model.safetensors": "f65d0f325faadc1e121c319e2faa41170d3fa07d8c89abd48ca5358d9a223de2",
            **SHARED,
        },
    ),
}


def fetch(output):
    """Download every model into `output`, and check each file."""
    for directory, (repository, revision, files) in MODELS.items():
        target = output / directory
        target.mkdir(parents=True)
        for name, expected in files.items():
            url = f"https://huggingface.co/{repository}/resolve/{revision}/{name}"
            print("+ fetch", url, flush=True)
            with (
                urllib.request.urlopen(url, timeout=300) as response,
                (target / name).open("wb") as file,
            ):
                shutil.copyfileobj(response, file)
            if digest(target / name) != expected:
                raise RuntimeError(f"{url} does not match its pinned digest")
