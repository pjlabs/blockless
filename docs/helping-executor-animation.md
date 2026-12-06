# Continuous queue: fixed pool versus helping

This animation illustrates the experimental `BlocklessHelpingExecutor` proposed in
[PR #41](https://github.com/pjlabs/blockless/pull/41), based on revision
[`68de011`](https://github.com/jimbao/blockless/commit/68de0116d5ab942ddc077712db3955b5789f1603).

![Both pools receive the same continuous request stream. Numbered items join the FIFO queue at the left and leave oldest-first at the right. The fixed pool's backlog grows and drains; helping workers dispatch waiting work onto virtual request callers.](animations/helping-executor.gif)

[View the still image](animations/helping-executor.png).

Both pools receive the same ongoing request stream and have four platform
workers. New requests enter from the left. Waiting requests line up in a FIFO
queue, with the oldest item at the right. When its head leaves, the remaining
items move forward. Green items show completed responses leaving the pool.

At a supported pending `get()`, helping workers retain their original caller
stacks and dispatch queued work onto virtual request threads. When a normal
platform worker is available, it takes work normally. A normal worker that frees
before a delayed helper launch also gets to take the queued request.

Supplier I/O already uses virtual threads in **both** pools. The additional
virtual request callers are the executor's contribution. Four limits the
platform request workers; it does not limit the shared JVM carrier threads or
the total number of requests in flight.

## The continuous loop

The arrival pattern repeats every 18 illustrative time units: twelve requests
arrive half a unit apart, followed by four more widely spaced requests. Every
request has the same four-unit I/O duration in both pools. Work keeps arriving
throughout the cycle, while the fixed queue grows and drains with the changing
arrival rate.

Both stable pools complete sixteen requests per period. Helping reduces queueing
delay during the busier part of the stream. This is not a benchmark, and dispatch
is slowed so the movement is visible.

The simulation runs eight warm-up periods before rendering. Worker assignments,
queued work, arriving items, virtual callers, and responses already in transit
all repeat at the boundary. The GIF loops continuously without clearing either
pool. Request labels 1–16 repeat with the arrival pattern, and a request running
on P4 continues across the boundary before completing in the next cycle.

## Regenerate

The renderer is documentation tooling and does not add a dependency to the Java
library. It requires Python 3.10+ and Pillow:

```sh
python3 -m pip install Pillow==12.3.0
python3 docs/animations/render_helping_executor.py
```

The command regenerates the 1200 × 900 GIF and PNG beside the script. The checked-in
images use Noto Sans Regular and Medium. The renderer also finds common Noto Sans,
DejaVu Sans, and Arial installations; explicit font files can be supplied with
`--font-regular` and `--font-medium`.

To check the illustrative scheduling assumptions without rendering:

```sh
python3 docs/animations/render_helping_executor.py --verify-only
```

The renderer checks identical arrivals and I/O durations, FIFO ordering, helper
eligibility, equal completions per period, bounded queues, and periodic worker
and flow state at every frame phase. Rendering also checks a pixel-identical seam,
decodes every GIF frame, verifies the 18-second continuous loop, and enforces the
10 MB GitHub image attachment limit.
