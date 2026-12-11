#!/usr/bin/env python3
"""Renders a terminal transcript as an SVG image, with GitHub's dark colors.

    python3 scripts/render_terminal.py session.txt docs/images/session.svg --title "..."

Lines that start with "$ " are commands, shown after a green prompt; every other line is
output, highlighted by kind: log lines, metrics, status fields, scan pairs and errors.
Needs Rich (`pip install rich`).
"""

import argparse
import io
import re

from rich.console import Console
from rich.terminal_theme import TerminalTheme
from rich.text import Text

GITHUB_DARK = TerminalTheme(
    (13, 17, 23),
    (230, 237, 243),
    [
        (72, 79, 88),
        (255, 123, 114),
        (63, 185, 80),
        (210, 153, 34),
        (88, 166, 255),
        (188, 140, 255),
        (57, 197, 207),
        (177, 186, 196),
    ],
    [
        (110, 118, 129),
        (255, 161, 152),
        (86, 211, 100),
        (227, 179, 65),
        (121, 192, 255),
        (210, 168, 255),
        (86, 212, 221),
        (255, 255, 255),
    ],
)

LOG = re.compile(r"^(\S+Z)\s+(INFO|WARN|ERROR|DEBUG)\s+(\S+?:)?(.*)$")
STATUS = re.compile(r"^([a-z_]+)(\s{2,})(.*)$")
METRIC = re.compile(r"^(strata_[a-z_]+)(\{[^}]*\})?\s+(\S+)$")


def command(line: str) -> Text:
    text = Text()
    text.append("$ ", style="bold green")
    for part in re.split(r"(\s+)", line[2:]):
        if part.startswith("--"):
            text.append(part, style="cyan")
        elif part in ("|", "&", "&&"):
            text.append(part, style="dim")
        else:
            text.append(part, style="bold")
    return text


def output(line: str) -> Text:
    if match := LOG.match(line):
        stamp, level, target, rest = match.groups()
        text = Text(stamp + " ", style="dim")
        colors = {"INFO": "green", "WARN": "yellow", "ERROR": "red", "DEBUG": "blue"}
        text.append(f"{level:>5} ", style=colors[level])
        if target:
            text.append(target, style="dim")
        body = Text(rest)
        body.highlight_regex(r"\b[a-z_]+=", "cyan")
        return text + body
    if line.startswith("strata-cli:") or line.startswith("Error"):
        return Text(line, style="red")
    if line.startswith("#"):
        return Text(line, style="dim italic")
    if line in ("OK", "ok"):
        return Text(line, style="bold green")
    if match := METRIC.match(line):
        name, labels, value = match.groups()
        text = Text(name, style="bright_blue")
        if labels:
            text.append(labels, style="magenta")
        text.append(" " + value, style="bold")
        return text
    if match := STATUS.match(line):
        name, gap, value = match.groups()
        return Text(name, style="bright_blue") + Text(gap) + Text(value, style="bold")
    if "\t" in line:
        key, _, value = line.partition("\t")
        return Text(key, style="cyan") + Text("  ") + Text(value)
    text = Text(line)
    text.highlight_regex(r"\bok\b|passed|\bOK\b", "bold green")
    text.highlight_regex(r"FAILED|failed: [1-9]\d*", "bold red")
    text.highlight_regex(r"^test \S+", "cyan")
    return text


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("transcript")
    parser.add_argument("svg")
    parser.add_argument("--title", default="bash")
    parser.add_argument("--width", type=int, default=110)
    args = parser.parse_args()

    console = Console(
        record=True,
        width=args.width,
        file=io.StringIO(),
        force_terminal=True,
        color_system="truecolor",
    )
    with open(args.transcript, encoding="utf-8") as transcript:
        for line in transcript.read().rstrip("\n").split("\n"):
            console.print(command(line) if line.startswith("$ ") else output(line))
    console.save_svg(args.svg, title=args.title, theme=GITHUB_DARK)


if __name__ == "__main__":
    main()
