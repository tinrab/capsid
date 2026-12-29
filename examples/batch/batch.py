"""Turn many texts into vectors, with the model that the caller picks.

Each sandbox loads one model and keeps it. It gets up to 64 texts at once, so
that the model works on them together. These models are small and need no GPU.

    hf download minishlab/potion-base-2M --local-dir models/small
    hf download minishlab/potion-base-8M --local-dir models/large
    capsid dataset create potion
    capsid dataset put potion models
    just build-batch-image batch.tar
    capsid image import --runtime gvisor --name batch batch.tar
    python3 batch.py
"""

import capsidpy

TEXTS = 1000
TOPICS = {
    "cooking": "a recipe for soup with onions and carrots, number {}",
    "space": "a rocket that flies to the moon with crew {}",
    "money": "a bank that lends money at {} percent interest",
    "music": "a song for violin and piano, opus {}",
}

app = capsidpy.App("batch", image="batch")


@app.cls(
    runtime="gvisor",
    memory_mib=1024,
    writable_mib=256,
    datasets={"/models": "potion"},
    calls_per_sandbox=64,
    batch=64,
    max_sandboxes=4,
)
class Embedder:
    model: str = capsidpy.parameter(default="small")

    @capsidpy.enter
    def load(self):
        from model2vec import StaticModel

        self.static = StaticModel.from_pretrained(f"/models/{self.model}")

    @capsidpy.method
    def embed(self, texts):
        """One vector for each text. `batch` is why this gets a list."""
        vectors = self.static.encode(texts, normalize=True)
        return [[round(float(value), 5) for value in vector] for vector in vectors]


def nearest(vector, others):
    """The name of the vector that points most in the same direction."""
    return max(
        others,
        key=lambda name: sum(a * b for a, b in zip(vector, others[name], strict=True)),
    )


def main():
    names = list(TOPICS)
    texts = [TOPICS[names[i % len(names)]].format(i) for i in range(TEXTS)]
    for model in ("small", "large"):
        embedder = Embedder(model=model)
        topics = dict(zip(names, embedder.embed.map(names), strict=True))
        vectors = list(embedder.embed.map(texts))
        right = sum(
            nearest(vector, topics) == names[i % len(names)]
            for i, vector in enumerate(vectors)
        )
        print(
            f"{model}: {len(vectors)} texts, {len(vectors[0])} numbers each, "
            f"{right} next to their topic"
        )


if __name__ == "__main__":
    with app.run():
        main()
