#!/usr/bin/env python3
"""Follow a first-install guide literally: run its commands and save its files as a reader would.

run-first-install.py <built page> <plain|laravel> <empty directory>

Every command block runs as it is printed. A block that starts a worker or a Server keeps running, like
in a terminal of its own. To test an unreleased SDK, point Composer's global configuration at it.
"""
import html
import os
import pathlib
import re
import signal
import subprocess
import sys
import time

# Section headings of the page, and what the last command of a section must print.
GUIDES = {
    "plain": {"directory": "durable-php-quickstart", "sections": {
        "1. Install the SDK": None, "2. Start the Server": None, "3. Copy the three files": None,
        "4. Run it": '"result":{"greeting":"hello, PHP"}'}, "last": "Clean up"},
    "laravel": {"directory": "durable-greeting", "sections": {
        "Run a first workflow in a new Laravel app": "Hello, Ada!",
        "Build the service-mode form as Laravel services": "Dear Ada, welcome to Laravel."}, "last": None},
}
RUNNING = {"php worker.php": "Registered and polling", "durable-workflow:work": "Registered and polling",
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
        self.root, self.directory, self.terminals, self.path = root, root, [], os.environ["PATH"]
        self.started = time.monotonic()

    def say(self, message):
        print(f"[{time.monotonic() - self.started:5.0f} s] {message}", flush=True)

    def terminal(self, command, log=None):
        environment = {**os.environ, "PATH": self.path}
        return subprocess.Popen(["bash", "-e", "-o", "pipefail", "-c", command], cwd=self.directory, env=environment, text=True,
                                stdout=log or subprocess.PIPE, stderr=subprocess.STDOUT, start_new_session=True)

    def keep_running(self, command, ready):
        path = self.root / f"terminal-{len(self.terminals)}.log"
        with path.open("w") as log:
            process = self.terminal(command, log)
        self.terminals.append((process, path, command))
        until = time.monotonic() + WAIT
        while ready not in path.read_text():
            if process.poll() is not None or time.monotonic() > until:
                sys.exit(f"This never said \"{ready}\":\n{command}\n{path.read_text()}")
            time.sleep(0.2)
        self.say("ready: " + next(line for line in path.read_text().splitlines() if ready in line).strip())

    def run(self, command):
        # What a block exports or where it goes stays, as in the reader's terminal.
        process = self.terminal(command + '\npwd > "$OLDPWD_FILE"\nprintf %s "$PATH" > "$PATH_FILE"\n'
                                .replace("$OLDPWD_FILE", str(self.root / "pwd")).replace("$PATH_FILE", str(self.root / "path")))
        try:
            output, _ = process.communicate(timeout=WAIT)
        except subprocess.TimeoutExpired:
            os.killpg(process.pid, signal.SIGKILL)
            sys.exit(f"No end after {WAIT} seconds:\n{command}")
        if process.returncode != 0:
            sys.exit(f"Exit code {process.returncode}:\n{command}\n{output}")
        self.directory = pathlib.Path((self.root / "pwd").read_text().strip())
        self.path = (self.root / "path").read_text()
        return output

    def save(self, code):
        name = re.search(r"^namespace (App[\\\w]*);.*?^final class (\w+)", code, re.S | re.M)
        if name:
            path = self.directory / ("app" + name[1][3:].replace("\\", "/")) / f"{name[2]}.php"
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
                if language == "php":
                    reader.save(code)
                    continue
                if language != "bash":
                    continue
                ready = next((line for command, line in RUNNING.items() if command in code), None)
                if ready:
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
    finally:
        reader.stop()
        if guide["last"]:
            for language, code in blocks.get(guide["last"], []):
                if language == "bash":
                    reader.run(code)
    reader.say("done")


if __name__ == "__main__":
    page, name, root = sys.argv[1:]
    root = pathlib.Path(root).resolve()
    root.mkdir(parents=True, exist_ok=True)
    follow(pathlib.Path(page).read_text(), GUIDES[name], root)
