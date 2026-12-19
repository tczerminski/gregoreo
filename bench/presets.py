"""Presets: which configurations run, for how long, and what is capped.

The grid is N x K x poll interval x scenario x durability mode. Running all
of it at full length takes hours (one WAL sync per sample, N x K check
evaluations per scrape), so each preset shortens data time per N and caps
the WAL grid. Every cap is written down here, in meta.json and in SUMMARY.md.
"""

from dataclasses import asdict, dataclass, field
from typing import Any

from bench.workload import SCENARIOS


@dataclass(frozen=True)
class Preset:
    name: str
    seed: int
    ks: tuple[int, ...]
    intervals: tuple[int, ...]
    memory_durations: dict[int, int]  # N -> seconds of data time, memory mode
    wal_durations: dict[int, int]  # N -> seconds of data time, wal mode
    wal_ks: tuple[int, ...]
    # Group commit (mode wal-batch): the WAL with one append_batch per scrape.
    batch_durations: dict[int, int]  # N -> seconds of data time
    batch_ks: tuple[int, ...]
    batch_max_n_bursts: int  # spike and storm in wal-batch only up to this N, K=1
    spike_max_n_memory: int  # spike multiplies series by 10: skip it above this N
    wal_spike_ks: tuple[int, ...]  # K values that also run the spike in wal mode
    spike_max_k_large_n: int  # spike at N > 100 in memory mode only up to this K
    mixed_ks: tuple[int, ...]  # K values of the mixed scenario (memory mode only)
    mixed_ns: tuple[int, ...]  # N values of the mixed scenario
    noise_repeats: int  # extra repeats of one configuration, to show run-to-run noise
    noise_config: tuple[str, str, int, int] = ("steady", "memory", 1000, 10)
    scenarios: tuple[str, ...] = SCENARIOS
    caps: tuple[str, ...] = field(default=())

    def to_json(self) -> dict[str, Any]:
        d = asdict(self)
        d["memory_durations"] = {str(k): v for k, v in self.memory_durations.items()}
        d["wal_durations"] = {str(k): v for k, v in self.wal_durations.items()}
        d["batch_durations"] = {str(k): v for k, v in self.batch_durations.items()}
        return d


FULL = Preset(
    name="full",
    seed=42,
    ks=(1, 10, 100),
    intervals=(1, 15, 60),
    memory_durations={100: 600, 1000: 180, 10000: 60},
    wal_durations={100: 120},
    wal_ks=(1, 10, 100),
    batch_durations={100: 120, 1000: 120, 10000: 60},
    batch_ks=(1, 10, 100),
    batch_max_n_bursts=1000,
    spike_max_n_memory=1000,
    wal_spike_ks=(1,),
    spike_max_k_large_n=10,
    mixed_ks=(10, 100, 1000),
    mixed_ns=(1000, 10000),
    noise_repeats=3,
    caps=(
        "Data time shrinks with N (memory: N=100 600 s, N=1000 180 s, N=10000 60 s): "
        "N=10000 x K=100 costs about 1 s of CPU per second of data for push and "
        "2.5 s for the three pollers.",
        "With 60 s of data, N=10000 sees a single 60 s poll tick: its utilization is "
        "right on average, its latency and miss statistics come from smaller N.",
        "WAL mode runs only N=100 (120 s of data): one sync per sample makes "
        "N=1000 already slower than real time on a laptop SSD.",
        "Spike (10x series for 30 s) runs up to N=1000 in memory mode (N=10000 "
        "would mean 100k series), at N=1000 only up to K=10 (K=100 alone took six "
        "minutes), and only with K=1 in WAL mode.",
        "Mixed (varied, selective checks) runs in memory mode only, N in {1000, 10000}, "
        "K in {10, 100, 1000}.",
        "Group commit (wal-batch: one append_batch, so one sync, per scrape) runs steady "
        "at N in {100, 1000, 10000} (120, 120, 60 s of data), K in {1, 10, 100}; spike and "
        "storm only up to N=1000 and with K=1.",
    ),
)

QUICK = Preset(
    name="quick",
    seed=42,
    ks=(1, 10),
    intervals=(1, 15, 60),
    memory_durations={100: 300, 1000: 60},
    wal_durations={100: 30},
    wal_ks=(1,),
    batch_durations={100: 30, 1000: 30},
    batch_ks=(1,),
    batch_max_n_bursts=0,
    spike_max_n_memory=1000,
    wal_spike_ks=(),
    spike_max_k_large_n=10,
    mixed_ks=(10, 100),
    mixed_ns=(1000,),
    noise_repeats=3,
    caps=(
        "Smoke-test grid: N in {100, 1000}, K in {1, 10}; use the full preset for "
        "anything published.",
        "Data time: memory N=100 300 s, N=1000 60 s; WAL N=100 30 s, K=1, no spike. "
        "With 30-60 s of data a 60 s poll ticks once.",
        "Mixed: memory mode, N=1000, K in {10, 100}.",
        "Group commit (wal-batch): steady only, N in {100, 1000}, 30 s, K=1.",
    ),
)

PRESETS = {p.name: p for p in (QUICK, FULL)}


@dataclass(frozen=True)
class Job:
    """One write pass for push per K, and one shared write pass for poll."""

    scenario: str
    mode: str
    n: int
    duration: int
    ks: tuple[int, ...]
    repeat: int = 0


def plan(preset: Preset) -> tuple[list[Job], list[str]]:
    """The jobs to run, and one line per configuration the caps skip."""
    jobs: list[Job] = []
    skipped: list[str] = []
    for mode, durations, ks in (
        ("memory", preset.memory_durations, preset.ks),
        ("wal", preset.wal_durations, preset.wal_ks),
        ("wal-batch", preset.batch_durations, preset.batch_ks),
    ):
        for n, duration in durations.items():
            for scenario in preset.scenarios:
                run_ks = ks
                if scenario == "mixed":
                    if mode != "memory" or n not in preset.mixed_ns:
                        skipped.append(f"mixed {mode} N={n}")
                        continue
                    jobs.append(Job(scenario, mode, n, duration, preset.mixed_ks))
                    continue
                if mode == "wal-batch" and scenario in ("spike", "storm"):
                    run_ks = (1,) if n <= preset.batch_max_n_bursts else ()
                elif scenario == "spike":
                    if mode == "memory" and n > preset.spike_max_n_memory:
                        run_ks = ()
                    elif mode == "memory" and n > 100:
                        run_ks = tuple(k for k in ks if k <= preset.spike_max_k_large_n)
                    elif mode == "wal":
                        run_ks = tuple(k for k in ks if k in preset.wal_spike_ks)
                for k in ks:
                    if k not in run_ks:
                        skipped.append(f"{scenario} {mode} N={n} K={k}")
                if run_ks:
                    jobs.append(Job(scenario, mode, n, duration, run_ks))
    scenario, mode, n, k = preset.noise_config
    duration = (preset.memory_durations if mode == "memory" else preset.wal_durations)[n]
    for repeat in range(1, preset.noise_repeats):
        jobs.append(Job(scenario, mode, n, duration, (k,), repeat))
    return jobs, skipped
