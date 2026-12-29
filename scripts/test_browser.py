#!/usr/bin/env python3
"""Drive browsers in sandboxes through the Python SDK, on a site of the suite's own.

A person opens the screen of a sleeping browser through the edge and signs in
there; whoever has a link to a browser watches its screen, uses it, or speaks to
its DevTools; copies of the browser and a later one with the same profile are
signed in too; a policy keeps a browser on one host, or behind a proxy, and
another opens only an app on its private network; and a secret goes only into
pages of its host. A recording shows what was on the screen. An agent drives a
browser over MCP, by code and by its screen, once whoever connected it gave it a
network. With `--runtime gvisor`, the daemon finds no KVM.
"""

import http.client
import json
import struct
import time
import urllib.parse
import zlib
from concurrent.futures import ThreadPoolExecutor
from functools import partial

import browser_site
from acceptance_arguments import BROWSER_IMAGE, suite_parser
from acceptance_http import follow, free_endpoint, unused_port
from acceptance_network import reenter_namespace
from acceptance_report import digest
from acceptance_suite import suite
from acceptance_websocket import Closed, Refused, WebSocket
from browser_site import (
    COLOR,
    OTHER,
    PASSWORD,
    PROXY_PASSWORD,
    PROXY_PORT,
    SHOP,
)
from cli_session import CliSession, seal_key
from host_prerequisites import runtime
from local_internet import DNS, PROXY, WEB, World
from mcp_client import Mcp

import capsidpy

SCREENS = "screens.apps.example"
SECRET = 'hunter2 "quoted"'
RETURN_KEY = 0xFF0D

# Where the button of a short question is on the screen.
DONE = (1200, 130)

COPIED = b"copied in the browser"

# Copies a text as a person does, since a page without TLS has no clipboard.
COPY = """
await page.evaluate(() => {
  const field = document.body.appendChild(document.createElement('textarea'));
  field.value = 'copied in the browser';
  field.select();
});
await page.keyboard.press('Control+c');
"""

# A page that asks after the code that opened it has ended.
ASK_LATER = """
await page.evaluate(() => {
  setTimeout(() => { document.title = `said ${confirm('Empty the cart?')}`; }, 1000);
});
"""

# The titles of the tabs, also while a dialog is open.
TITLES = """
const tabs = await fetch('http://127.0.0.1:9222/json/list');
console.log((await tabs.json()).map(({ title }) => title).join());
"""

# An app that only sandboxes on its private network can reach.
APP = "http.createServer((_, answer) => answer.end('inside')).listen(80)"

# Where the middle of the password field is on the screen.
FIELD = """
const field = await page.locator('[name=password]').boundingBox();
const window_ = await page.evaluate(() => [
  screenX + (outerWidth - innerWidth) / 2, screenY + outerHeight - innerHeight]);
return [window_[0] + field.x + field.width / 2, window_[1] + field.y + field.height / 2];
"""


class Screen:
    """A VNC client on the WebSocket of a screen's page, as far as a person's
    clicks and typing need one."""

    def __init__(self, port, path, cookie=""):
        headers = {
            "Host": SCREENS,
            "Origin": f"http://{SCREENS}",
            "Cookie": cookie,
        }
        self.socket = WebSocket(port, path, headers, timeout=90)
        self.received = b""
        assert self.read(12).startswith(b"RFB 003.")
        self.socket.send(b"RFB 003.008\n")
        assert 1 in self.read(self.read(1)[0])
        self.socket.send(b"\x01")
        assert self.read(4) == bytes(4)
        self.socket.send(b"\x01")
        self.size = struct.unpack("!HH", self.read(4))

    def look(self):
        """Asks for the whole picture, with four bytes a pixel."""
        colors = struct.pack("!BBBBHHHBBBxxx", 32, 24, 0, 1, 255, 255, 255, 0, 8, 16)
        self.socket.send(bytes(4) + colors)
        self.socket.send(struct.pack("!BBHHHH", 3, 0, 0, 0, *self.size))

    def drain(self):
        """All that came so far, which the frames of the WebSocket leave legible."""
        self.socket.sock.setblocking(False)
        try:
            while data := self.socket.sock.recv(1 << 16):
                self.received += data
        except BlockingIOError:
            pass
        self.socket.sock.setblocking(True)
        return self.received

    def read(self, length):
        while len(self.received) < length:
            self.received += self.socket.receive()
        data, self.received = self.received[:length], self.received[length:]
        return data

    def point(self, x, y, buttons):
        self.socket.send(struct.pack("!BBHH", 5, buttons, round(x), round(y)))

    def click(self, x, y):
        for buttons in (0, 1, 0):
            self.point(x, y, buttons)

    def type(self, text):
        for key in [*map(ord, text), RETURN_KEY]:
            for down in (1, 0):
                self.socket.send(struct.pack("!BBxxI", 4, down, key))


def pixels(png):
    """The size of an RGB PNG, and a function that gives the color at a point."""
    assert png.startswith(b"\x89PNG\r\n\x1a\n")
    chunks, at = {}, 8
    while at < len(png):
        length, kind = struct.unpack_from("!I4s", png, at)
        data = png[at + 8 : at + 8 + length]
        chunks[kind] = chunks.get(kind, b"") + data
        at += length + 12
    width, height, depth, color = struct.unpack_from("!IIBB", chunks[b"IHDR"])
    assert (depth, color) == (8, 2)
    packed, stride = zlib.decompress(chunks[b"IDAT"]), width * 3
    rows, above = [], bytearray(stride)
    for start in range(0, len(packed), stride + 1):
        kind, row = packed[start], bytearray(packed[start + 1 : start + 1 + stride])
        for index in range(stride):
            left = row[index - 3] if index > 2 else 0
            corner = above[index - 3] if index > 2 else 0
            up = above[index]
            estimate = left + up - corner
            paeth = min((left, up, corner), key=lambda value: abs(estimate - value))
            added = (0, left, up, (left + up) // 2, paeth)[kind]
            row[index] = (row[index] + added) & 0xFF
        rows.append(row)
        above = row
    return (width, height), lambda x, y: tuple(rows[y][x * 3 : x * 3 + 3])


def playwright(report, browser):
    """What ordinary Playwright code and pages expect of a browser."""
    webgl = browser.run(
        "return page.evaluate(() =>"
        " document.createElement('canvas').getContext('webgl') !== null)"
    ).value
    saved = browser.run(
        "const [download] = await Promise.all([page.waitForEvent('download'),"
        " page.evaluate(() => { location.href = '/receipt'; })]);"
        "await download.saveAs('/tmp/receipt'); return download.suggestedFilename();"
    ).value
    report.check(
        "a page has WebGL, and code gets the file that a page downloads",
        webgl
        and browser.fs.read("/tmp/receipt").decode() == browser_site.RECEIPT
        and browser.fs.read(f"/home/browser/Downloads/{saved}").decode()
        == browser_site.RECEIPT,
    )


def dialogs(report, session, edge, browser):
    """A dialog waits for a person while no code runs, and holds up no code."""
    before = title(browser)
    control = address(browser.link("control").url)
    screen = Screen(edge, control)
    browser.run(ASK_LATER)

    def confirmed():
        screen.type("")
        node = ("node", "--input-type=module", "-e", TITLES)
        return b"said true" in browser.exec(*node).stdout

    session.wait(confirmed, 30)
    screen.socket.close()
    browser.run(ASK_LATER)
    time.sleep(3)
    left = browser.run("return page.title()")
    during = browser.run("return page.evaluate(() => confirm('Pay now?'))")
    browser.run(f"await page.evaluate(() => {{ document.title = {before!r}; }})")
    report.check(
        "a person answers a dialog, and code goes on after one and says so",
        left.value == "said false"
        and "Empty the cart?" in "".join(left.log)
        and during.value is False
        and "Pay now?" in "".join(during.log),
    )


def screens(report, session, edge, browser):
    """What a program draws shows on the screen, and a person's typing arrives
    in the program, through the edge and from sleep."""
    shot = report.directory / "screen.png"
    session.command("screen", browser.name, "--shot", shot)
    size, color = pixels(shot.read_bytes())
    report.check(
        "a screenshot shows what the browser drew",
        size == (1280, 800) and color(size[0] // 2, size[1] * 3 // 4) == COLOR,
    )

    x, y = browser.run(FIELD).value
    page = f"http://{SCREENS}/{browser.name}"
    session.command(
        *("route", "put", "screens", "--screens", "--access", "people"),
        *("--host", SCREENS),
    )

    def answered():
        client = http.client.HTTPConnection("127.0.0.1", edge, timeout=10)
        try:
            client.request("GET", f"/{browser.name}", headers={"Host": SCREENS})
            return client.getresponse().status
        finally:
            client.close()

    session.wait(lambda: answered() == 401, 30)
    session.command("sleep", browser.name)
    session.wait(
        lambda: session.inspect(browser.name)["observed"]["kind"] == "stopped", 90
    )
    state = session.inspect(browser.name)["observed"]["kind"]
    refused = refusal(Screen, edge, f"/{browser.name}")
    report.check(
        "without a pass nobody reaches a screen, and it sleeps on",
        refused == 401 and session.inspect(browser.name)["observed"]["kind"] == state,
    )

    link = session.command("open", "--print", page).strip()
    screen = Screen(edge, f"/{browser.name}", follow(link)[2])
    screen.click(x, y)
    focused = "return page.evaluate(() => document.activeElement.tagName)"
    session.wait(lambda: browser.run(focused).value == "INPUT", 30)
    screen.type(PASSWORD)
    session.wait(lambda: title(browser) == "Signed in", 30)
    screen.socket.close()
    report.check(
        "a person with a pass wakes the browser and signs in on its screen",
        screen.size == size
        # A wake that failed would have booted another browser.
        and session.inspect(browser.name).get("sleep_error") is None,
    )


def refusal(connect, *arguments):
    """The status that a connection is refused with, if it is."""
    try:
        connect(*arguments).socket.close()
    except Refused as error:
        return error.status
    return None


def ending(socket):
    """Why the server closes a socket; nothing if it cuts it."""
    try:
        while True:
            socket.receive()
    except Closed as closed:
        return closed.reason
    except ConnectionError:
        return ""


class DevTools:
    """A client of the protocol that Playwright speaks to a browser."""

    def __init__(self, port, path):
        self.socket = WebSocket(port, path, {"Host": SCREENS}, timeout=30)

    def call(self, method):
        self.socket.send(json.dumps({"id": 1, "method": method}))
        return json.loads(self.socket.receive())["result"]


def address(url):
    """What a client asks the edge for to use a link."""
    return "{0.path}?{0.query}".format(urllib.parse.urlsplit(url))


def links(report, session, edge, api, browser, other):
    """A link does what its kind says, for one sandbox, while its maker may."""
    credentials = report.root / "links.json"
    node = session.json("whoami")["controller"]
    session.command(
        *("token", "create", "links"),
        *("--credentials", credentials, "--server", f"{node}={api}"),
    )
    cli = capsidpy.Cli(binary=str(session.capsid), credentials=credentials)
    made = capsidpy.Sandbox(cli, browser.name)
    view, control, devtools = (
        address(made.link(kind).url) for kind in ("view", "control", "devtools")
    )
    browser.run(
        "await page.evaluate(() => {"
        " window.clicks = 0; addEventListener('mousedown', () => { clicks += 1; }); });"
    )
    clicks = "return page.evaluate(() => clicks)"

    watched = Screen(edge, view)
    middle = [side // 2 for side in watched.size]
    # The edge hangs up at once, so nothing may follow.
    watched.point(*middle, buttons=1)
    ended = ending(watched.socket)
    untouched = browser.run(clicks).value
    used = Screen(edge, control)
    used.click(*middle)
    session.wait(lambda: browser.run(clicks).value == 1, 30)
    used.socket.close()
    report.check(
        "a link to view ends at the first click, and one to control clicks",
        ended == "This link only shows the screen." and untouched == 0,
    )

    used, watched = Screen(edge, control), Screen(edge, view)
    browser.run(COPY)
    session.wait(lambda: COPIED in used.drain(), 30)
    # The picture comes after the text would have.
    watched.look()
    picture = watched.size[0] * watched.size[1] * 4
    session.wait(lambda: len(watched.drain()) > picture, 30)
    report.check(
        "a link to view shows the screen without what someone copied",
        COPIED not in watched.drain(),
    )
    for screen in (used, watched):
        screen.socket.close()

    lent = made.link("view")
    watched = Screen(edge, address(lent.url))
    lent.remove()
    ending(watched.socket)
    report.check(
        "a link that its maker ends also ends its connections",
        refusal(Screen, edge, address(lent.url)) == 403,
    )

    client = DevTools(edge, devtools)
    version = client.call("Browser.getVersion")["product"]
    refused = [
        refusal(Screen, edge, view.replace(browser.name, other.name, 1)),
        refusal(DevTools, edge, view.replace("?", "/devtools?")),
        refusal(Screen, edge, devtools.replace("/devtools", "")),
    ]
    report.check(
        "a program speaks to the browser's DevTools, and a link opens nothing else",
        version.startswith("Chrome/") and refused == [403] * 3,
    )

    session.command("token", "revoke", "links")
    ending(client.socket)
    refused = [refusal(Screen, edge, control), refusal(DevTools, edge, devtools)]
    report.check(
        "links end once their maker's token is revoked",
        refused == [403] * 2,
    )


def title(browser):
    return browser.run("return 0").title


def private(report, session, start, cli):
    """A browser with no way out opens an app on its private network."""
    session.command("network", "create", "shop", "--service", "web:80")
    app = capsidpy.Sandbox.create(
        "browser", network="shop", provide=["web:80"], egress="none", cli=cli
    )
    with app:
        app.spawn("node", "-e", APP)
        with start(
            "inside", network="shop", allow=["web:80"], egress="none"
        ) as browser:
            opened = browser.run(
                "await page.goto('http://web/', { timeout: 30_000 });"
                "return page.textContent('body');"
            )
    report.check(
        "a browser without egress opens an app on its private network",
        opened.value == "inside",
    )


def copies(report, browser):
    """Both copies are signed in, and don't see what the other does."""
    forks = browser.fork(2)
    try:
        for number, fork in enumerate(forks):
            fork.run(
                f"await page.goto({json.dumps(SHOP)});"
                f"await page.evaluate(() => {{ localStorage.note = 'copy {number}'; }});"
            )
        notes = [
            fork.run("return page.evaluate(() => localStorage.note)")
            for fork in (*forks, browser)
        ]
    finally:
        for fork in forks:
            fork.remove()
    report.check(
        "two copies of the browser are signed in and go their own ways",
        [note.title for note in notes] == ["Signed in"] * 3
        and [note.value for note in notes] == ["copy 0", "copy 1", None],
    )


def recording(report, session, browser, viewer):
    """What the first browser showed before it slept can be watched after it
    stopped, and its code couldn't change it."""
    listed = browser.exec("ls", "/var/lib/recordings").stdout.decode().split()
    spoiled = browser.exec(
        *("sh", "-c", "pkill ffmpeg; rm -f /var/lib/recordings/*"), user="browser"
    )
    browser.stop()
    copied = report.directory / listed[0]
    session.command("cp", f"{browser.name}:/var/lib/recordings/{listed[0]}", copied)
    session.command("cp", copied, f"{viewer.name}:/tmp/recording.mp4")
    viewer.exec(
        *("ffmpeg", "-v", "error", "-sseof", "-1", "-i", "/tmp/recording.mp4"),
        *("-frames:v", "1", "/tmp/recording.png"),
        check=True,
    )
    size, color = pixels(viewer.fs.read("/tmp/recording.png"))
    shown = color(size[0] // 2, size[1] * 3 // 4)
    report["recording"] = {"files": listed, "shown": shown}
    report.check(
        "a recording has the screen until the browser slept, and its code can't end it",
        len(listed) > 1
        and spoiled.returncode != 0
        and all(abs(one - other) < 8 for one, other in zip(shown, COLOR, strict=True)),
    )


def secrets(report, browser):
    refused = []
    browser.run("await context.clearCookies(); await page.reload();")
    try:
        browser.fill("[name=password]", "PASSWORD")
    except capsidpy.Conflict as error:
        refused.append(str(error))
    left = browser.run("return page.locator('[name=password]').inputValue()").value
    # A page of the secret's host, without a server for it.
    browser.run(
        "await context.route('http://localhost/**', (route) =>"
        " route.fulfill({ contentType: 'text/html', body: '<input>' }));"
        "await page.goto('http://localhost/');"
    )
    browser.fill("input", "PASSWORD")
    read = "const value = await page.locator('input').inputValue();"
    typed = browser.run(f"{read} console.log(value); return [value, value.length];")
    report["secret"] = {"refused": refused, "left": left, "typed": typed}
    report.check(
        "a secret is typed only on its host, and results name it instead",
        len(refused) == 1
        and left == ""
        and typed.value == ["[PASSWORD]", len(SECRET)]
        and typed.log == ["[PASSWORD]"],
    )


def put_policy(report, session, name, **spec):
    path = report.root / f"{name}.json"
    limits = {
        "concurrent": 32,
        "requests": 1000,
        "bytes": 1 << 30,
        "lifetime_ms": 600_000,
        "idle_ms": 60_000,
    }
    path.write_text(json.dumps({"kind": "policy", "spec": {**spec, "limits": limits}}))
    session.command("egress", "put", name, "--file", path)


def policy(report, session, start):
    host = urllib.parse.urlsplit(SHOP).hostname
    shop = {"destination": {"host": host, "port": 80}, "operation": "http"}
    put_policy(report, session, "shop", permissions=[shop])
    with start("fenced", egress_policy="shop") as browser:
        reached = title(browser)
        # The gateway answers for the host that the policy leaves out.
        answered = browser.run(
            f"return (await page.goto({json.dumps(OTHER)})).status()"
        ).value
        report["fenced"] = {"reached": reached, "answered": answered}
        report.check(
            "a policy with one host keeps the browser on it",
            reached == "Sign in" and answered == 403,
        )


def asked(report, session, edge, mcp):
    """An agent waits for a person, who clicks Done on the browser's screen."""

    def ask(timeout):
        question = {"message": "Sign in, please.", "timeout_ms": timeout}
        return mcp.answer("browser_ask", sandbox="helper", **question)["done"]

    unanswered = ask(1000)
    link = session.json("link", "create", "helper", "--control")
    screen = Screen(edge, address(link["url"]))
    shot = report.directory / "question.png"
    with ThreadPoolExecutor() as pool:
        answer = pool.submit(ask, 60_000)
        while not answer.done():
            time.sleep(1)
            session.command("screen", "helper", "--shot", shot)
            screen.click(*DONE)
    screen.socket.close()
    report.check(
        "an agent asks a person, and goes on when they click Done",
        answer.result() and not unanswered,
    )


def proxied(report, session, start):
    """All of a browser's connections come from its proxy, whose password no
    program in the sandbox sees."""
    for name, password in (("proxy", PROXY_PASSWORD), ("wrong", "wrong")):
        secret = session.json("secret", "put", name, input=password)["reference"]
        put_policy(
            report,
            session,
            name,
            permissions="any",
            via={
                "proxy": {"host": "proxy.capsid.test", "port": PROXY_PORT},
                "login": {"username": "ana-{instance}", "secret": secret},
            },
        )

    # A WebSocket needs a tunnel, and a page over HTTP none.
    visit = """
      const visitor = await (await page.goto(url + 'visitor')).text();
      const opened = await page.evaluate((socket) => new Promise((done) => {
        const connection = new WebSocket(socket);
        connection.onclose = () => done(false);
        connection.onopen = () => done(true);
      }), url.replace('http', 'ws') + 'echo');
      return [visitor, opened];
    """
    with start("abroad", egress_policy="proxy") as browser:
        identity = session.inspect("abroad")["id"].replace("-", "")
        visitor, tunneled = browser.run(
            f"const url = {json.dumps(OTHER)};{visit}"
        ).value
        held = session.command("exec", "abroad", "--", "env")
    with start("refused", egress_policy="wrong") as browser:
        answer = browser.run(
            f"const answer = await page.goto({json.dumps(OTHER)});"
            "return [answer.status(), answer.headers()];"
        ).value
    report["proxied"] = {"visitor": visitor, "refused": answer}
    report.check(
        "a browser's connections come from its proxy, without the password inside",
        visitor == f"{PROXY} ana-{identity}"
        and tunneled
        and PROXY_PASSWORD not in held,
    )
    report.check(
        "a proxy that refuses the password is named, and its answer kept back",
        answer[0] == 502
        and answer[1]["x-capsid-egress-error"] == "proxy_refused"
        and "secret realm" not in str(answer),
    )


def agent(report, session, edge):
    log = (report.directory / "mcp.log").open("wb")
    report.defer(log.close)
    offline = Mcp(session, log)
    report.defer(offline.process.kill)
    offline.initialize()
    refusal, failed = offline.call("browser_start", name="helper", url=SHOP)
    offline.close()
    report.check(
        "over MCP a browser needs a network that the model can't take",
        failed and refusal["failure"] == "permission_denied",
    )

    secret = "PASSWORD=shop-password@localhost"
    mcp = Mcp(session, log, "--egress", "public", "--secret", secret)
    report.defer(mcp.process.kill)
    mcp.initialize()
    started = mcp.answer("browser_start", name="helper", url=SHOP)
    looked, picture = mcp.picture(
        "browser_run",
        sandbox="helper",
        code="return page.locator('body').ariaSnapshot()",
        screenshot=True,
    )
    size, color = pixels(picture)
    report["mcp"] = {"started": started, "looked": looked}
    report.check(
        "over MCP an agent starts a browser and sees its page",
        started["screen"].startswith(f"http://{SCREENS}")
        and started["screen"].endswith("/helper")
        and started["secrets"] == [{"name": "PASSWORD", "host": "localhost"}]
        and "textbox" in looked["value"]
        and color(size[0] // 2, size[1] * 3 // 4) == COLOR,
    )

    x, y = mcp.answer("browser_run", sandbox="helper", code=FIELD)["value"]
    mcp.picture(
        "screen_act",
        sandbox="helper",
        actions=[
            {"kind": "click", "x": round(x), "y": round(y)},
            {"kind": "type", "text": PASSWORD},
            {"kind": "press", "keys": "Enter"},
        ],
    )
    signed_in = mcp.answer(
        "browser_run",
        sandbox="helper",
        code="await page.waitForFunction(() => document.title === 'Signed in');",
    )
    _, picture = mcp.picture("screen_shot", sandbox="helper")
    size, color = pixels(picture)
    report.check(
        "over MCP an agent signs in with the screen's mouse and keyboard",
        signed_in["title"] == "Signed in"
        and color(size[0] // 2, size[1] * 3 // 4) != COLOR,
    )
    asked(report, session, edge, mcp)
    mcp.answer("sandbox_remove", sandbox="helper")
    mcp.close()


def main():
    parser = suite_parser(__doc__, "capsid", "assets", "runtime", image=BROWSER_IMAGE)
    args = parser.parse_args()
    reenter_namespace()
    with suite(
        args,
        requires=partial(runtime, args.runtime),
        image_sha256=digest(args.image),
        runtime=args.runtime,
    ) as report:
        internet = World(DNS, WEB, PROXY)
        report.defer(internet.close)
        internet.serve(report.directory / "site.log", browser_site.__file__)
        edge, api = unused_port(), free_endpoint()
        seal = seal_key(args.capsid, report.root / "seal.key")
        session = CliSession(
            args.capsid,
            report.state(),
            report.directory,
            args.assets,
            daemon_args=(
                *("--edge", f"127.0.0.1:{edge}", "--api-listen", api),
                *("--dns-upstream", DNS, "--seal-file", seal),
            ),
            default_egress=None,
            kvm=args.runtime != "gvisor",
        )
        report.defer(session.stop_daemon)
        report.defer(session.remove_everything)
        session.start()
        session.import_image(args.image, "browser", runtime=args.runtime)
        session.command("secret", "put", "shop-password", input=SECRET)
        cli = capsidpy.Cli(binary=str(args.capsid), socket=session.socket_path)

        def start(name, **options):
            return capsidpy.Browser.start(SHOP, name=name, cli=cli, **options)

        secret = {"PASSWORD": "shop-password@localhost"}
        with start("one", profile="ana", secrets=secret, record=True) as first:
            playwright(report, first)
            screens(report, session, edge, first)
            copies(report, first)
            with start("viewer") as viewer:
                links(report, session, edge, api, first, viewer)
                dialogs(report, session, edge, first)
                recording(report, session, first, viewer)
        with start("two", profile="ana", secrets=secret) as browser:
            report["kept"] = title(browser)
            report.check(
                "a new browser with the profile is still signed in",
                report["kept"] == "Signed in",
            )
            secrets(report, browser)
        private(report, session, start, cli)
        policy(report, session, start)
        proxied(report, session, start)
        agent(report, session, edge)
        report.succeed()


if __name__ == "__main__":
    main()
