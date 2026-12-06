#!/usr/bin/env python3
"""Render a periodic FIFO workload for the helping-executor documentation."""
from __future__ import annotations

import argparse
import hashlib
import json
from dataclasses import dataclass
from pathlib import Path
from PIL import Image, ImageChops, ImageDraw, ImageFont

WIDTH, HEIGHT, SCALE, FPS = 1200, 900, 2, 20
# Integer centiseconds keep events and the loop seam exact.
PERIOD, IO_TIME, HELPER_DELAY = 1800, 400, 35
APPROACH, TRANSFER, QUEUE_ENTRY, QUEUE_SHIFT, RESPONSE_TRAVEL = 300, 40, 20, 25, 300
ARRIVALS = (0, 50, 100, 150, 200, 250, 300, 350, 400, 450, 500, 550,
            750, 1000, 1250, 1500)
LOOP_START = 545
RESPONSE_WIDTH = 24
BACKGROUND = (255, 255, 255)
INK, MUTED, TRACK, LINE = (31, 35, 40), (89, 99, 110), (239, 241, 243), (216, 222, 228)
BLUE, BLUE_SOFT, GREEN, GREEN_SOFT = (9, 105, 218), (221, 239, 255), (26, 127, 55), (218, 251, 225)


@dataclass(frozen=True)
class Request:
    sequence: int
    arrival: int
    start: int
    end: int
    worker: int | None
    virtual: bool = False
    launcher: int | None = None

    @property
    def number(self) -> int:
        return self.sequence % len(ARRIVALS) + 1


def schedule(helping: bool) -> list[Request]:
    """Warm up eight periods, then include future events for seam-crossing motion."""
    available = [-10**9] * 4
    result = []
    for cycle in range(-8, 9):
        for index, offset in enumerate(ARRIVALS):
            sequence, arrival = cycle * len(ARRIVALS) + index, cycle * PERIOD + offset
            preferred = sequence % 4
            idle = [worker for worker, ready in enumerate(available) if ready <= arrival]
            virtual = False
            if idle:
                # Any idle worker may win; this tie rule repeats its identity.
                worker = preferred if preferred in idle else idle[0]
                start = arrival
            elif helping and min(available) > arrival + HELPER_DELAY:
                worker, start, virtual = None, arrival + HELPER_DELAY, True
            else:
                # FIFO; a normal worker wins if it frees before the delayed helper.
                worker = available.index(min(available))
                start = available[worker]
            end = start + IO_TIME
            if worker is not None:
                available[worker] = end
            result.append(Request(sequence, arrival, start, end,
                                  None if worker is None else worker + 1,
                                  virtual, preferred + 1 if virtual else None))
    return result


SCHEDULES = (schedule(False), schedule(True))


def state(records: list[Request], time: int) -> dict:
    return {
        "queued": [r for r in records if r.arrival <= time < r.start],
        "callers": [r for r in records if r.virtual and r.start <= time < r.end],
        "incoming": [r for r in records if r.arrival - APPROACH <= time < r.arrival],
        "transfers": [r for r in records if r.start <= time < r.start + TRANSFER],
        "responses": [r for r in records if r.end <= time < r.end + RESPONSE_TRAVEL],
        "dispatch": [r for r in records if r.virtual and r.arrival <= time < r.start],
        "workers": [next((r for r in records if r.worker == worker and r.start <= time < r.end), None)
                    for worker in range(1, 5)],
    }


def signature(records: list[Request], time: int) -> tuple:
    def key(r):
        return (r.number, r.arrival - time, r.start - time, r.end - time, r.worker, r.virtual)
    current = state(records, time)
    return tuple(tuple(key(r) if r else None for r in current[name]) for name in current)


def verify_schedule() -> dict:
    fixed, helping = SCHEDULES
    assert len(ARRIVALS) * IO_TIME < 4 * PERIOD, "Both queues must be stable."
    for before, after in zip(fixed, helping):
        assert before.arrival == after.arrival and before.end - before.start == after.end - after.start == IO_TIME
    peaks = []
    for records in SCHEDULES:
        peaks.append(max(len(state(records, t)["queued"]) for t in range(PERIOD)))
        assert sum(0 <= r.arrival < PERIOD for r in records) == len(ARRIVALS)
        assert sum(0 <= r.end < PERIOD for r in records) == len(ARRIVALS)
        completions = sorted(r.end for r in records if 0 <= r.end < PERIOD)
        gaps = [b - a for a, b in zip(completions, completions[1:] + [completions[0] + PERIOD])]
        assert 492 * min(gaps) / RESPONSE_TRAVEL >= RESPONSE_WIDTH, "Response tokens must remain distinct."
        for t in range(0, PERIOD, 5):
            assert signature(records, t) == signature(records, t + PERIOD)
            current = state(records, t)
            assert len(current["queued"]) <= 5 and len(current["callers"]) <= 4
            assert len({r.number % 4 for r in current["callers"]}) == len(current["callers"])
        # A real task crosses the boundary; no queue/worker state is wiped.
        assert state(records, 0)["workers"][3].number == 16
        assert state(records, PERIOD)["workers"][3].number == 16
        queued = [r for r in records if r.start > r.arrival]
        assert all(a.start <= b.start for a, b in zip(queued, queued[1:])), "Queue claims must be FIFO."
    for request in helping:
        if request.virtual:
            waiter = next(r for r in helping if r.worker == request.launcher and r.start <= request.arrival < r.end)
            assert waiter.start + TRANSFER < request.arrival and waiter.end > request.start
    assert peaks == [5, 1]
    fixed_delay = sum(r.start - r.arrival for r in fixed if 0 <= r.arrival < PERIOD)
    helping_delay = sum(r.start - r.arrival for r in helping if 0 <= r.arrival < PERIOD)
    assert fixed_delay > helping_delay
    return {"period_ms": PERIOD * 10, "arrivals_per_period": len(ARRIVALS),
            "completions_per_pool_per_period": len(ARRIVALS), "peak_queues": peaks,
            "periodic_worker_and_flow_state": True}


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
        self.font_files, self.fonts = (regular, medium), {}
        self.image = Image.new("RGB", (WIDTH * SCALE, HEIGHT * SCALE), BACKGROUND)
        self.draw = ImageDraw.Draw(self.image)
        self.text((40, 26), "Continuous arrivals. Less queueing.", 38, medium=True)
        self.text((40, 84), "Same repeating workload · same I/O time · four platform workers per pool", 22, MUTED)
        for x, title in ((40, "Fixed pool"), (632, "Helping executor · PR #41")):
            self.text((x, 137), title, 26, medium=True)
            self.line([(x, 207), (x + 528, 207)], LINE)
            self.text((x, 222), "Incoming", 18, MUTED)
            self.text((x + 194, 222), "FIFO queue", 19, MUTED)
            self.line([(x + 8, 270), (x + 188, 270)], LINE)
            self.line([(x + 178, 264), (x + 188, 270), (x + 178, 276)], LINE)
            self.line([(x + 190, 246), (x + 508, 246)], LINE)
            self.line([(x + 190, 294), (x + 508, 294)], LINE)
            self.line([(x + 508, 246), (x + 508, 294)], LINE)
            self.text((x + 194, 301), "newest", 16, MUTED)
            self.text((x + 504, 301), "oldest", 16, MUTED, anchor="rt")
            self.text((x, 340), "4 platform workers", 19, MUTED)
            self.text((x, 520), "Virtual request callers", 19, MUTED)
            self.text((x, 662), "Responses leaving the pool", 19, MUTED)
            self.line([(x + 12, 716), (x + 514, 716)], LINE)
            self.line([(x + 504, 710), (x + 514, 716), (x + 504, 722)], LINE)
            for index in range(4):
                self.text((self.center(x, index), 475), f"P{index + 1}", 17, MUTED, anchor="mt")
        self.line([(600, 133), (600, 749)], LINE)
        self.text((40, 787), "New work joins at the left. The oldest queued request leaves from the right.", 22, medium=True)
        self.text((40, 834), "Supplier I/O uses virtual threads in both pools. Shared JVM carriers omitted.", 18, MUTED)
        self.text((40, 865), "Illustrative repeating load · dispatch slowed for visibility · not a benchmark", 18, MUTED)
        self.base = self.image.copy()
        self.routes = {}

    def token(self, x, y, number, fill, color=INK, size=32):
        self.rect((x - size / 2, y - 15, x + size / 2, y + 15), fill, radius=4)
        self.text((x, y - 12), str(number), 18, color, anchor="mt")

    @staticmethod
    def rounded_route(points):
        samples = [points[0]]
        for i in range(1, len(points) - 1):
            a, b, c = points[i - 1:i + 2]
            incoming = ((b[0] - a[0]) ** 2 + (b[1] - a[1]) ** 2) ** 0.5
            outgoing = ((c[0] - b[0]) ** 2 + (c[1] - b[1]) ** 2) ** 0.5
            if not incoming or not outgoing:
                continue
            cut = min(16, incoming / 2, outgoing / 2)
            before = (b[0] - (b[0] - a[0]) * cut / incoming, b[1] - (b[1] - a[1]) * cut / incoming)
            after = (b[0] + (c[0] - b[0]) * cut / outgoing, b[1] + (c[1] - b[1]) * cut / outgoing)
            samples.append(before)
            for step in range(1, 13):
                p, u = step / 12, 1 - step / 12
                samples.append((u * u * before[0] + 2 * u * p * b[0] + p * p * after[0],
                                u * u * before[1] + 2 * u * p * b[1] + p * p * after[1]))
        samples.append(points[-1])
        lengths = [((b[0] - a[0]) ** 2 + (b[1] - a[1]) ** 2) ** 0.5 for a, b in zip(samples, samples[1:])]
        return samples, lengths, sum(lengths)

    def queue_x(self, x, records, request, time):
        rank = sum(1 - smooth((time - older.start) / QUEUE_SHIFT)
                   for older in records if older.sequence < request.sequence
                   and older.start > older.arrival and older.start > time - QUEUE_SHIFT)
        target = x + 474 - 48 * rank
        return x + 190 + (target - x - 190) * smooth((time - request.arrival) / QUEUE_ENTRY)

    def transfer_route(self, x, request):
        key = (x, request.number, request.worker, request.virtual, request.start > request.arrival)
        if key not in self.routes:
            source = x + (474 if request.start > request.arrival else 190)
            target = self.center(x, (request.number - 1) % 4 if request.virtual else request.worker - 1)
            turn, end = (560, 588) if request.virtual else (380, 429)
            points = [(source, 270), (x + 514, 270), (x + 514, turn), (target, turn), (target, end)]
            self.routes[key] = self.rounded_route(points)
        return self.routes[key]

    def panel(self, x, records, time):
        current = state(records, time)
        self.text((x + 528, 125), str(len(current["queued"])), 42, medium=True, anchor="rt")
        self.text((x + 528, 177), "queued", 17, MUTED, anchor="rt")
        self.text((x + 528, 520), f'{len(current["callers"])} live', 19, MUTED, anchor="rt")
        for request in current["incoming"]:
            progress = (time - request.arrival + APPROACH) / APPROACH
            cx, fade = x + 16 + 174 * progress, smooth(progress / 0.08)
            self.token(cx, 270, request.number, blend(BACKGROUND, BLUE_SOFT, fade), blend(BACKGROUND, INK, fade), 26)
        for request in current["queued"]:
            self.token(self.queue_x(x, records, request, time), 270, request.number,
                       (182, 219, 255) if request is current["queued"][0] else BLUE_SOFT)
        for i, task in enumerate(current["workers"]):
            cx = self.center(x, i)
            helps = any(r.launcher == i + 1 for r in current["dispatch"])
            fill = TRACK if task is None else blend(BLUE_SOFT, (182, 219, 255), 0.7 if helps else 0)
            self.rect((cx - 54, 393, cx + 54, 465), fill)
            starting = task is not None and time < task.start + TRANSFER
            self.text((cx, 399), "…" if starting else f"R{task.number}" if task else "—", 24, medium=True, anchor="mt")
            label = "idle" if task is None else "starting" if starting else "helping" if helps else "I/O wait"
            self.text((cx, 435), label, 17, MUTED, anchor="mt")
        for request in current["callers"]:
            if time >= request.start + TRANSFER:
                cx = self.center(x, (request.number - 1) % 4)
                self.circle(cx, 588, 25, BLUE_SOFT)
                self.text((cx, 575), f"R{request.number}", 21, medium=True, anchor="mt")
        if not current["callers"]:
            self.text((x + 264, 575), "—", 20, MUTED, anchor="mt")
        for request in current["transfers"]:
            route = self.transfer_route(x, request)
            self.line(route[0], LINE)
            progress = (time - request.start) / TRANSFER
            px, py = self.along(route, smooth(progress))
            fade = 1 - smooth((progress - 0.88) / 0.12)
            self.token(px, py, request.number, blend(BACKGROUND, BLUE_SOFT, fade), blend(BACKGROUND, INK, fade))
        for request in current["responses"]:
            progress = (time - request.end) / RESPONSE_TRAVEL
            fade = smooth(progress / 0.06) * (1 - smooth((progress - 0.94) / 0.06))
            self.token(x + 16 + 492 * progress, 716, request.number,
                       blend(BACKGROUND, GREEN_SOFT, fade), blend(BACKGROUND, GREEN, fade), RESPONSE_WIDTH)

    def render(self, time):
        self.image = self.base.copy()
        self.draw = ImageDraw.Draw(self.image)
        for x, records in zip((40, 632), SCHEDULES):
            self.panel(x, records, time)
        return self.image.resize((WIDTH, HEIGHT), Image.Resampling.LANCZOS)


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



def render_assets(output: Path, regular: str, medium: str) -> dict:
    renderer = Renderer(regular, medium)
    output.mkdir(parents=True, exist_ok=True)
    first, seam = renderer.render(LOOP_START), renderer.render(LOOP_START + PERIOD)
    assert ImageChops.difference(first, seam).getbbox() is None, "The seam must preserve every visible item."
    first.save(output / "helping-executor.png", optimize=True)
    palette_sample = Image.new("RGB", (WIDTH * 2, HEIGHT * 2))
    for (x, y), time in zip(((0, 0), (WIDTH, 0), (0, HEIGHT), (WIDTH, HEIGHT)), (100, 330, 545, 765)):
        palette_sample.paste(renderer.render(time), (x, y))
    palette = palette_sample.quantize(colors=256, method=Image.Quantize.MEDIANCUT)
    frames, durations, previous = [], [], None
    for tick in range(LOOP_START, LOOP_START + PERIOD, 100 // FPS):
        image = renderer.render(tick).quantize(palette=palette, dither=Image.Dither.NONE)
        if previous is not None and ImageChops.difference(previous, image).getbbox() is None:
            durations[-1] += 1000 // FPS
        else:
            frames.append(image)
            durations.append(1000 // FPS)
            previous = image
    target = output / "helping-executor.gif"
    frames[0].save(target, save_all=True, append_images=frames[1:], duration=durations,
                   optimize=True, disposal=1, loop=0,
                   comment=b"pjlabs/blockless#41 at 68de011; periodic illustrative workload; not a benchmark.")
    with Image.open(target) as gif:
        assert gif.format == "GIF" and gif.size == (WIDTH, HEIGHT) and gif.info["loop"] == 0
        elapsed = 0
        for index in range(gif.n_frames):
            gif.seek(index)
            gif.load()
            elapsed += gif.info.get("duration", 0)
        assert elapsed == PERIOD * 10
        assert target.stat().st_size < 10_000_000, "Keep the GitHub image below 10 MB."
        return {"size": gif.size, "frames": gif.n_frames, "duration_ms": elapsed,
                "loop": "continuous", "pixel_identical_seam": True, "bytes": target.stat().st_size,
                "sha256": hashlib.sha256(target.read_bytes()).hexdigest()}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", type=Path, default=Path(__file__).resolve().parent)
    parser.add_argument("--font-regular")
    parser.add_argument("--font-medium")
    parser.add_argument("--verify-only", action="store_true", help="Check the periodic schedule without rendering.")
    args = parser.parse_args()
    checked = verify_schedule()
    if args.verify_only:
        print(json.dumps(checked, indent=2))
        return
    result = render_assets(args.output_dir, font_path(args.font_regular, False), font_path(args.font_medium, True))
    print(json.dumps({**checked, **result}, indent=2))


if __name__ == "__main__":
    main()
