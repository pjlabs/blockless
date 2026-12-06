#!/usr/bin/env python3
"""Render the four-worker comparison with Pillow (documentation tooling only)."""

from __future__ import annotations

import argparse
import hashlib
import json
from dataclasses import dataclass
from pathlib import Path

from PIL import Image, ImageChops, ImageDraw, ImageFont


WIDTH, HEIGHT, SCALE, FPS = 1200, 800, 2, 20
DURATIONS = (12, 13, 14, 15, 3, 3.5, 4, 4.5)
HELPED_STARTS = (2.2, 2.8, 3.4, 4)
LAUNCHERS = (1, 1, 3, 4)
BACKGROUND = (255, 255, 255)
INK = (31, 35, 40)
MUTED = (89, 99, 110)
TRACK = (239, 241, 243)
LINE = (216, 222, 228)
BLUE = (9, 105, 218)
BLUE_SOFT = (221, 239, 255)
GREEN = (26, 127, 55)
GREEN_SOFT = (218, 251, 225)


@dataclass(frozen=True)
class Request:
    number: int
    start: float
    end: float
    worker: int | None
    virtual: bool = False
    launcher: int | None = None

    @property
    def claim(self) -> float:
        return self.start - 0.65 if self.virtual else self.start


def schedule(helping: bool) -> list[Request]:
    available = [0.0] * 4
    result = []
    for index, duration in enumerate(DURATIONS):
        virtual = helping and index >= 4
        worker = None if virtual else available.index(min(available))
        start = HELPED_STARTS[index - 4] if virtual else available[worker]
        end = start + duration
        if worker is not None:
            available[worker] = end
        result.append(Request(index + 1, start, end, None if worker is None else worker + 1,
                              virtual, LAUNCHERS[index - 4] if virtual else None))
    return result


SCHEDULES = (schedule(False), schedule(True))


def state(records: list[Request], time: float) -> dict:
    return {
        "queued": [r for r in records[4:] if time < r.claim],
        "callers": [r for r in records if r.virtual and r.start <= time < r.end],
        "done": [r for r in records if time >= r.end],
        "dispatch": [r for r in records if r.virtual and r.claim <= time < r.start],
        "workers": [next((r for r in records if r.worker == worker and r.start <= time < r.end), None)
                    for worker in range(1, 5)],
    }


def verify_schedule() -> None:
    fixed, helping = SCHEDULES
    for before, after in zip(fixed, helping):
        assert before.end - before.start == after.end - after.start
    for time in (0, 2, 4.2, 6, 9.3, 11.9):
        for records in SCHEDULES:
            assert [r.number for r in state(records, time)["workers"]] == [1, 2, 3, 4]
    assert len(state(fixed, 9.3)["done"]) == 0
    assert len(state(helping, 9.3)["done"]) == 4
    assert len(state(fixed, 9.3)["queued"]) == 4
    assert len(state(helping, 9.3)["queued"]) == 0
    assert len(state(helping, 4.2)["callers"]) == 4
    assert max(r.end for r in fixed) == 19.5
    assert max(r.end for r in helping) == 15
    for index in range(4):
        assert fixed[index].end == helping[index].end


def smooth(value: float) -> float:
    p = max(0.0, min(1.0, value))
    return p * p * (3 - 2 * p)


def blend(a: tuple, b: tuple, p: float) -> tuple:
    return tuple(round(x + (y - x) * p) for x, y in zip(a, b))


def font_path(explicit: str | None, medium: bool) -> str:
    if explicit:
        return explicit
    names = (["/usr/share/fonts/google-noto/NotoSans-Medium.ttf"] if medium else []) + [
        "/usr/share/fonts/google-noto/NotoSans-Regular.ttf",
        "/usr/share/fonts/truetype/noto/NotoSans-Regular.ttf",
        "/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf",
        "/usr/share/fonts/dejavu-sans-fonts/DejaVuSans.ttf",
        "/Library/Fonts/Arial.ttf",
        "C:/Windows/Fonts/arial.ttf",
    ]
    for name in names:
        if Path(name).is_file():
            return name
    raise SystemExit("No supported font found; pass --font-regular and --font-medium.")


class Renderer:
    def __init__(self, regular: str, medium: str):
        self.font_files = (regular, medium)
        self.fonts = {}
        self.base = Image.new("RGB", (WIDTH * SCALE, HEIGHT * SCALE), BACKGROUND)
        self.image = self.base
        self.draw = ImageDraw.Draw(self.image)
        self.text((40, 26), "More progress with four platform workers", 38, medium=True)
        self.text((40, 84), "Same eight requests · identical illustrative I/O durations", 22, MUTED)
        for x, title in ((40, "Fixed pool"), (632, "Helping executor · PR #41")):
            self.text((x, 137), title, 26, medium=True)
            self.line([(x, 207), (x + 528, 207)], LINE)
            self.text((x, 223), "Queue", 19, MUTED)
            self.text((x, 308), "4 platform workers", 19, MUTED)
            self.text((x, 465), "Virtual request callers", 19, MUTED)
            self.text((x, 578), "Responses sent", 19, MUTED)
            for index in range(4):
                self.text((self.center(x, index), 341), f"P{index + 1}", 17, MUTED, anchor="mt")
        self.line([(600, 133), (600, 644)], LINE)
        self.text((40, 720), "Supplier I/O uses virtual threads in both pools. Shared JVM carriers omitted.", 18, MUTED)
        self.text((40, 751), "Illustrative timing · dispatch slowed for visibility · not a benchmark", 18, MUTED)
        self.base = self.image.copy()
        self.routes = {(x, i): self.make_route(x, i) for x in (40, 632) for i in range(4)}

    def font(self, size: int, medium: bool = False):
        key = (size, medium)
        if key not in self.fonts:
            self.fonts[key] = ImageFont.truetype(self.font_files[medium], size * SCALE)
        return self.fonts[key]

    def text(self, position, value, size, color=INK, medium=False, anchor="lt"):
        self.draw.text(tuple(round(n * SCALE) for n in position), value,
                       font=self.font(size, medium), fill=color, anchor=anchor)

    def rect(self, box, fill, radius=5):
        self.draw.rounded_rectangle(tuple(round(n * SCALE) for n in box), radius=radius * SCALE, fill=fill)

    def circle(self, x, y, radius, fill):
        self.draw.ellipse(tuple(round(n * SCALE) for n in (x - radius, y - radius, x + radius, y + radius)), fill=fill)

    def line(self, points, fill, width=1.5):
        self.draw.line([(round(x * SCALE), round(y * SCALE)) for x, y in points], fill=fill,
                       width=round(width * SCALE), joint="curve")

    @staticmethod
    def center(x, index):
        return x + 24 + 120 * (index + 0.5)

    def make_route(self, x, index):
        cx = self.center(x, index)
        points = [(cx, 269), (cx, 298), (x + 514, 298), (x + 514, 505), (cx, 505), (cx, 534)]
        samples = [points[0]]
        for i in range(1, len(points) - 1):
            a, b, c = points[i - 1:i + 2]
            incoming = ((b[0] - a[0]) ** 2 + (b[1] - a[1]) ** 2) ** 0.5
            outgoing = ((c[0] - b[0]) ** 2 + (c[1] - b[1]) ** 2) ** 0.5
            cut = min(16, incoming / 2, outgoing / 2)
            before = (b[0] - (b[0] - a[0]) * cut / incoming, b[1] - (b[1] - a[1]) * cut / incoming)
            after = (b[0] + (c[0] - b[0]) * cut / outgoing, b[1] + (c[1] - b[1]) * cut / outgoing)
            samples.append(before)
            for step in range(1, 13):
                p = step / 12
                u = 1 - p
                samples.append((u * u * before[0] + 2 * u * p * b[0] + p * p * after[0],
                                u * u * before[1] + 2 * u * p * b[1] + p * p * after[1]))
        samples.append(points[-1])
        lengths = [((b[0] - a[0]) ** 2 + (b[1] - a[1]) ** 2) ** 0.5 for a, b in zip(samples, samples[1:])]
        return samples, lengths, sum(lengths)

    @staticmethod
    def along(route, progress):
        samples, lengths, total = route
        distance = progress * total
        for i, length in enumerate(lengths):
            if distance <= length or i == len(lengths) - 1:
                f = distance / length if length else 0
                return (samples[i][0] + (samples[i + 1][0] - samples[i][0]) * f,
                        samples[i][1] + (samples[i + 1][1] - samples[i][1]) * f)
            distance -= length
        return samples[0]

    def panel(self, x, records, time):
        current = state(records, time)
        self.text((x + 528, 125), f'{len(current["done"])}/8', 42, medium=True, anchor="rt")
        self.text((x + 528, 177), "responses sent", 17, MUTED, anchor="rt")
        self.text((x + 528, 223), f'{len(current["queued"])} queued', 19, MUTED, anchor="rt")
        self.text((x + 528, 465), f'{len(current["callers"])} live', 19, MUTED, anchor="rt")
        for i in range(4):
            cx = self.center(x, i)
            request = records[i + 4]
            if time < request.claim:
                self.rect((cx - 27, 251, cx + 27, 287), TRACK)
                self.text((cx, 257), f"R{i + 5}", 20, anchor="mt")
            task = current["workers"][i]
            helps = any(r.launcher == i + 1 for r in current["dispatch"])
            fill = TRACK if task is None else blend(BLUE_SOFT, (182, 219, 255), 0.7 if helps else 0)
            self.rect((cx - 54, 371, cx + 54, 441), fill)
            self.text((cx, 377), f"R{task.number}" if task else "—", 24, medium=True, anchor="mt")
            label = "idle" if task is None else "running" if time < task.start + 0.8 else "helping" if helps else "waiting"
            self.text((cx, 411), label, 17, MUTED, anchor="mt")
            if any(r.number == i + 5 for r in current["callers"]):
                self.circle(cx, 534, 25, BLUE_SOFT)
                self.text((cx, 521), f"R{i + 5}", 21, medium=True, anchor="mt")
        if not current["queued"]:
            self.text((x + 264, 257), "—", 20, MUTED, anchor="mt")
        if not current["callers"]:
            self.text((x + 264, 520), "—", 20, MUTED, anchor="mt")
        for request in current["dispatch"]:
            route = self.routes[(x, request.number - 5)]
            self.line(route[0], LINE)
            p = (time - request.claim) / (request.start - request.claim)
            px, py = self.along(route, smooth(p))
            opacity = 1 - smooth((p - 0.9) / 0.1)
            self.circle(px, py, 18, blend(BACKGROUND, BLUE_SOFT, opacity))
            self.text((px, py - 12), f"R{request.number}", 18, blend(BACKGROUND, INK, opacity), anchor="mt")
        for i, request in enumerate(records):
            cx = x + 24 + 60 * (i + 0.5)
            progress = smooth((time - request.end) / 0.35)
            self.circle(cx, 625, 19, blend(TRACK, GREEN_SOFT, progress))
            self.text((cx, 614), f"R{i + 1}", 17,
                      blend(MUTED, GREEN, progress), medium=bool(progress), anchor="mt")

    def render(self, time):
        self.image = self.base.copy()
        self.draw = ImageDraw.Draw(self.image)
        for x, records in zip((40, 632), SCHEDULES):
            self.panel(x, records, time)
        if time < 1.4:
            caption = "Same workload: eight requests reach each four-worker pool."
        elif time < 4.2:
            caption = "At get(), workers dispatch queued requests onto virtual threads."
        elif time < 5.2:
            caption = "Eight requests in flight. Still four platform request workers."
        elif time < 8.5:
            caption = "Helped requests finish while the original four workers wait."
        elif time < 12:
            caption = "Four extra responses. The original four workers are still waiting."
        elif time < 15:
            caption = "Original requests resume on the same workers in both pools."
        elif time < 19.5:
            caption = "Helping has finished all eight; the fixed pool is still catching up."
        else:
            caption = "Same work completed. Helping started queued requests earlier."
        self.text((40, 672), caption, 23, medium=True)
        return self.image.resize((WIDTH, HEIGHT), Image.Resampling.LANCZOS)


def render_assets(output: Path, regular: str, medium: str) -> dict:
    renderer = Renderer(regular, medium)
    output.mkdir(parents=True, exist_ok=True)
    poster = renderer.render(9.3)
    poster.save(output / "helping-executor.png", optimize=True)
    palette_sample = Image.new("RGB", (WIDTH * 2, HEIGHT * 2))
    for (x, y), time in zip(((0, 0), (WIDTH, 0), (0, HEIGHT), (WIDTH, HEIGHT)), (0, 1.9, 4.4, 9.3)):
        palette_sample.paste(renderer.render(time), (x, y))
    palette = palette_sample.quantize(colors=256, method=Image.Quantize.MEDIANCUT)
    frames, durations = [], []
    previous = None

    def append(image, milliseconds):
        nonlocal previous
        indexed = image.quantize(palette=palette, dither=Image.Dither.NONE)
        if previous is not None and ImageChops.difference(previous, indexed).getbbox() is None:
            durations[-1] += milliseconds
        else:
            frames.append(indexed)
            durations.append(milliseconds)
            previous = indexed

    append(poster, 900)
    for index in range(21 * FPS + 1):
        append(renderer.render(index / FPS), 1000 // FPS)
        if index == round(9.3 * FPS):
            append(poster, 1500)
    append(poster, 2500)
    target = output / "helping-executor.gif"
    # Encode three actual passes rather than relying on viewer-specific loop counts.
    repeated = frames * 3
    repeated_durations = durations * 3
    repeated[0].save(target, save_all=True, append_images=repeated[1:], duration=repeated_durations,
                     optimize=True, disposal=1,
                     comment=b"Illustration of pjlabs/blockless#41 at 68de011; not a benchmark; three passes.")
    with Image.open(target) as gif:
        assert gif.format == "GIF" and gif.size == (WIDTH, HEIGHT)
        assert "loop" not in gif.info, "The export must stop after its encoded three passes."
        elapsed = 0
        for index in range(gif.n_frames):
            gif.seek(index)
            gif.load()
            elapsed += gif.info.get("duration", 0)
        assert elapsed == sum(repeated_durations)
        assert target.stat().st_size < 10_000_000, "GitHub image attachments must stay below 10 MB."
        result = {"size": gif.size, "frames": gif.n_frames, "duration_ms": elapsed,
                  "passes": 3, "bytes": target.stat().st_size,
                  "sha256": hashlib.sha256(target.read_bytes()).hexdigest()}
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", type=Path, default=Path(__file__).resolve().parent)
    parser.add_argument("--font-regular")
    parser.add_argument("--font-medium")
    parser.add_argument("--verify-only", action="store_true", help="Check the illustrative schedule without rendering.")
    args = parser.parse_args()
    verify_schedule()
    if args.verify_only:
        print("Illustrative schedule checks passed.")
        return
    result = render_assets(args.output_dir, font_path(args.font_regular, False), font_path(args.font_medium, True))
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
