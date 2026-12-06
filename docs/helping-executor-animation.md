# Four platform workers: fixed pool versus helping

This animation illustrates the experimental `BlocklessHelpingExecutor` proposed in
[PR #41](https://github.com/pjlabs/blockless/pull/41), based on revision
[`68de011`](https://github.com/jimbao/blockless/commit/68de0116d5ab942ddc077712db3955b5789f1603).

![Two pools receive the same eight requests. Both keep R1–R4 on four platform workers. The helping pool dispatches R5–R8 to virtual request callers and sends four responses while those requests remain queued in the fixed pool.](animations/helping-executor.gif)

[View the still image](animations/helping-executor.png).

Both pools receive the same eight requests with the same illustrative I/O
durations. R1–R4 run on P1–P4 in both pools. At a supported pending `get()`, the
helping workers retain those original caller stacks and dispatch queued R5–R8
onto virtual request threads. The helped requests can complete while the
original platform callers are still waiting.

Supplier I/O already uses virtual threads in **both** pools. The additional
virtual request callers are the executor's contribution. Four limits the
platform request workers; it does not limit the shared JVM carrier threads or
the total number of requests in flight.

The timings are illustrative, and dispatch is slowed so the movement is visible.
This is not a benchmark. The GIF contains three passes and stops on the comparison
where helping has sent four responses while the fixed pool still has four queued.

## Regenerate

The renderer is documentation tooling and does not add a dependency to the Java
library. It requires Python 3.10+ and Pillow:

```sh
python3 -m pip install Pillow==12.3.0
python3 docs/animations/render_helping_executor.py
```

The command regenerates the 1200 × 800 GIF and PNG beside the script. The checked-in
images use Noto Sans Regular and Medium. The renderer also finds common Noto Sans,
DejaVu Sans, and Arial installations; explicit font files can be supplied with
`--font-regular` and `--font-medium`.

To check the illustrative scheduling assumptions without rendering:

```sh
python3 docs/animations/render_helping_executor.py --verify-only
```

The renderer checks equal task durations, the four original platform callers,
the early-response comparison, GIF decoding, the three-pass duration, and the
10 MB GitHub image attachment limit.
