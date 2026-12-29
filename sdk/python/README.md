# Capsid for Python

Run Python functions in [Capsid](https://github.com/tinrab/capsid) sandboxes, control single sandboxes and browsers, and use Capsid from a program inside one.

## Install

```sh
pip install capsidpy
```

You need Python 3.12 or later, and no other Python package.
Outside a sandbox, the SDK also needs the `capsid` command, with access to a daemon.

## Sandboxes

```python
import capsidpy

with capsidpy.Sandbox.create("docker.io/library/python:3.13-slim") as box:
    box.fs.write("/root/hello.py", "print('hello')")
    print(box.exec("python3", "/root/hello.py", check=True).text)

    # Copies of the running sandbox, with its memory, programs, and files
    for copy in box.fork(3):
        print(copy.exec("python3", "/root/hello.py", check=True).text)
        copy.remove()
```

The sandbox is removed at the end of the `with` block.

## Functions

```python
import capsidpy

app = capsidpy.App("numbers", image=capsidpy.Image().pip("numpy"))


@app.function(memory_mib=1024, timeout=60)
def mean(values):
    import numpy

    return float(numpy.mean(values))


if __name__ == "__main__":
    with app.run():
        print(mean.remote([1, 2, 3]))
        print(list(mean.map([[1, 2], [3, 4]])))
```

Each call runs in a sandbox, and `map` runs many of them at once.
With `app.deploy()` in place of `app.run()`, the functions stay, and other programs can call them.

## Browsers

```python
import capsidpy

with capsidpy.Browser.start("https://example.com") as browser:
    print(browser.run("return page.title()").value)
    with open("page.png", "wb") as picture:
        picture.write(browser.screenshot())
```

`run` takes [Playwright](https://playwright.dev/docs/api/class-page) code.
Build the image of the browser once, with `capsid browser build`.

## Inside a sandbox

A program in a sandbox needs neither the `capsid` command nor a token.
What it can use depends on the sandbox's settings:

```python
import capsidpy

print(capsidpy.identity()["name"])

# Start another sandbox
child = capsidpy.spawn("resize", "docker.io/library/alpine:3.22", ["echo", "done"])
child.wait()
print(child.logs()["text"])
child.remove()

# Store a file in a bucket
capsidpy.Bucket("reports").put("2026/report.txt", b"all is well")
```

There are also ledgers, replicas, KMS keys, certificates, and operators.
The [reference](https://capsid.rabzelj.com/docs/reference/python-sdk) lists every name.
