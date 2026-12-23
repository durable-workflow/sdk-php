#!/usr/bin/env python3
"""Follow a first-install guide literally: run its commands and save its files as a reader would.

run-first-install.py <plain|laravel|symfony> < built-page.html

Every command block runs as it is printed. A block that starts a worker or a Server keeps running, like
in a terminal of its own. To test an unreleased SDK, point Composer's global configuration at it.
With DW_FROM_IMAGE set to a Server image, `dw server:start-dev` runs that image, and no `dw` is downloaded.
"""
import html
import os
import pathlib
import re
import signal
import subprocess
import sys
import tempfile
import time

# Section headings of the page, and what the last command of a section must print.
GUIDES = {
    "plain": {"directory": "durable-php-quickstart", "sections": {
        "1. Install the SDK": None, "2. Start the Server": None, "3. Copy the three files": None,
        "4. Run it": '"result":{"greeting":"hello, PHP"}'}, "last": "Clean up"},
    "laravel": {"directory": "durable-greeting", "sections": {
        "Run a first workflow in a new Laravel app": "Hello, Ada!",
        "Build the service-mode form as Laravel services": "Dear Ada, welcome to Laravel."}, "last": None},
    "symfony": {"directory": "durable-greeting", "sections": {
        "1. Create the project": None, "2. Start the Server": None, "3. Turn on the bundle": None,
        "4. Save three files": None, "5. Run it": "Hello, Ada!", "Test it": "OK (1 test, "}, "last": None},
}
RUNNING = {"php worker.php": "Registered and polling", "durable-workflow:work": "Registered and polling",  # and Symfony's durable-workflow:worker
           "dw server:start-dev": "listening on"}
WAIT = 240


def text(fragment):
    return html.unescape(re.sub(r"<[^>]+>", "", fragment)).strip()


def sections(page):
    """The code blocks below each h2 heading, up to the next h2 or h3."""
    parts = re.split(r"<h([23])[^>]*>(.*?)</h\1>", page, flags=re.S)
    found = {}
    for level, title, body in zip(parts[1::3], parts[2::3], parts[3::3]):
        if level == "2":
            name = text(re.sub(r"<a [^>]*header-anchor.*?</a>", "", title, flags=re.S)).strip("# ")
            found[name] = []
            for tag, code in re.findall(r"(<pre[^>]*>)(.*?)</pre>", body, flags=re.S):
                language = re.search(r"language-(\w+)", tag + code[:200])
                found[name].append((language[1] if language else "", text(code) + "\n"))
    return found


class Reader:
    def __init__(self, root):
        self.root, self.directory, self.terminals, self.exports = root, root, [], ""
        self.started = time.monotonic()

    def say(self, message):
        print(f"[{time.monotonic() - self.started:5.0f} s] {message}", flush=True)

    def terminal(self, command, log=None):
        return subprocess.Popen(["bash", "-e", "-o", "pipefail", "-c", self.exports + command], cwd=self.directory, text=True,
                                stdout=log or subprocess.PIPE, stderr=subprocess.STDOUT, start_new_session=True)

    def keep_running(self, command, ready):
        path = self.root / f"terminal-{len(self.terminals)}.log"
        with path.open("w") as log:
            process = self.terminal(command, log)
        self.terminals.append((process, path, command))
        self.export(command)
        until = time.monotonic() + WAIT
        while ready not in path.read_text():
            if process.poll() is not None or time.monotonic() > until:
                sys.exit(f"This never said \"{ready}\":\n{command}\n{path.read_text()}")
            time.sleep(0.2)
        self.say("ready: " + next(line for line in path.read_text().splitlines() if ready in line).strip())

    def run(self, command):
        # Where a block goes and what it exports stays, as in the reader's terminal.
        process = self.terminal(f"{command}\npwd > {self.root / 'pwd'}\n")
        try:
            output, _ = process.communicate(timeout=WAIT)
        except subprocess.TimeoutExpired:
            os.killpg(process.pid, signal.SIGKILL)
            sys.exit(f"No end after {WAIT} seconds:\n{command}")
        if process.returncode != 0:
            sys.exit(f"Exit code {process.returncode}:\n{command}\n{output}")
        self.directory = pathlib.Path((self.root / "pwd").read_text().strip())
        self.export(command)
        return output

    def export(self, command):
        """Keep complete one-line exports for the next blocks. Lines of a file that the block writes aren't exports."""
        if "<<" not in command:
            self.exports += "".join(re.findall(r'^export \w+="[^"(]*"\n', command, re.M))

    def save(self, code):
        name = re.search(r"^namespace (App[\\\w]*);.*?^final class (\w+)", code, re.S | re.M)
        named = re.match(r"(?:<\?php\n\n)?(?://|#) (config/[\w/]+\.(?:php|yaml))\n", code)
        if named:
            path = self.directory / named[1]
            path.write_text(code)
            self.say(f"saved {named[1]}")
        elif name:
            source = "app" if (self.directory / "artisan").exists() else "src"
            folder = name[1][3:].replace("\\", "/")
            path = self.directory / ("tests" if folder == "/Tests" else source + folder) / f"{name[2]}.php"
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(code)
            self.say(f"saved {path.relative_to(self.directory)}")
        elif code.startswith("Artisan::command("):
            with (self.directory / "routes/console.php").open("a") as file:
                file.write("\n" + code)
            self.say("added to routes/console.php")

    def stop(self, marker=""):
        for process, path, command in self.terminals[::-1]:  # the Server last
            if marker in command:
                if process.poll() is None:
                    os.killpg(process.pid, signal.SIGINT)
                try:
                    process.wait(30)
                except subprocess.TimeoutExpired:
                    os.killpg(process.pid, signal.SIGKILL)
                problems = [line for line in path.read_text().splitlines() if re.search(r"\b(ERROR|WARNING)\b", line)]
                if problems:
                    self.say("problems in this terminal:\n" + "\n".join(problems))
                self.terminals.remove((process, path, command))


def order(reader):
    """Run the example of the start pages, and restart its worker while the workflow waits."""
    def printed(line):
        until = time.monotonic() + WAIT
        while line not in reader.terminals[-1][1].read_text():
            if time.monotonic() > until:
                sys.exit(f"The worker of order.php never printed \"{line}\":\n{reader.terminals[-1][1].read_text()}")
            time.sleep(0.2)
        reader.say(line)

    reader.say("## docs/examples/order.php")
    source = pathlib.Path(__file__).resolve().parents[2] / "docs/examples/order.php"
    (reader.directory / "order.php").write_text(source.read_text())
    reader.keep_running("php order.php\n", "Registered and polling")
    reader.run("php order.php 1001\n")
    printed("Charging for order 1001")
    reader.stop("order.php")
    reader.keep_running("php order.php\n", "Registered and polling")
    printed("Shipping order 1001")
    if "Charging" in reader.terminals[-1][1].read_text():
        sys.exit("The order was charged twice.")
    reader.stop("order.php")


def follow(page, guide, root):
    reader, blocks = Reader(root), sections(page)
    missing = [name for name in [*guide["sections"], guide["last"]] if name and not blocks.get(name)]
    if missing:
        sys.exit(f"The page has no such section with commands: {missing}. It has: {list(blocks)}")
    try:
        for name, expected in guide["sections"].items():
            reader.say(f"## {name}")
            reader.stop("durable-workflow:work")  # new handlers need a new worker
            output, worker = "", next((c for lang, c in blocks[name] if "durable-workflow:work" in c), "php artisan durable-workflow:work\n")
            commands = [command for language, command in blocks[name] if language == "bash"]
            for language, code in blocks[name]:
                if language in ("php", "yaml"):
                    reader.save(code)
                    continue
                if language != "bash":
                    continue
                ready = next((line for command, line in RUNNING.items() if command in code), None)
                if ready:
                    if os.environ.get("DW_FROM_IMAGE"):
                        stand_in = pathlib.Path(__file__).resolve().with_name("dw-from-image.sh")
                        code = re.sub(r"^curl .*/install\.sh \| sh$", f"install -D {stand_in} ~/.local/bin/dw", code, flags=re.M)
                    reader.keep_running(code, ready)
                    continue
                if guide["directory"] == "durable-greeting" and "artisan app:" in code and not any("durable-workflow:work" in c for _, _, c in reader.terminals):
                    reader.keep_running(worker, RUNNING["durable-workflow:work"])
                if code.startswith(f"cd {guide['directory']}\n"):
                    reader.directory = root  # a new terminal
                output = reader.run(code)
                if code == commands[-1] and expected:
                    reader.say(output.strip())
                    if expected not in output:
                        sys.exit(f"Expected {expected}")
        if guide["directory"] == "durable-php-quickstart":
            reader.directory = root
            again = reader.run(commands[-1])
            reader.say("a second time: " + again.strip())
            if expected not in again:
                sys.exit(f"Expected {expected}")
            reader.directory = root / guide["directory"]
            order(reader)
    finally:
        reader.stop()
        if guide["last"]:
            for language, code in blocks.get(guide["last"], []):
                if language == "bash":
                    reader.run(code)
    reader.say("done")


if __name__ == "__main__":
    follow(sys.stdin.read(), GUIDES[sys.argv[1]], pathlib.Path(tempfile.mkdtemp(prefix="first-install-")))
