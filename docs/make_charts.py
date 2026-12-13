"""Builds the README charts from numbers recorded in results/v2/*.txt (values copied verbatim)."""
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

BLUE, ORANGE = "#257de0", "#f47230"
TXT, TXT2, GRID = "#191919", "#666666", "#e6e6e6"
plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 10, "text.color": TXT,
                     "axes.edgecolor": GRID, "axes.labelcolor": TXT2, "xtick.color": TXT2, "ytick.color": TXT2,
                     "axes.spines.top": False, "axes.spines.right": False, "axes.grid": True,
                     "grid.color": GRID, "grid.linewidth": 0.8, "axes.axisbelow": True, "figure.dpi": 150})

def bars(ax, labels, vals, colors, fmt, title, unit):
    b = ax.bar(labels, vals, color=colors, width=0.55, edgecolor="white", linewidth=2)
    for r, v in zip(b, vals):
        ax.text(r.get_x() + r.get_width() / 2, v, fmt(v), ha="center", va="bottom", fontsize=10, color=TXT)
    ax.set_title(title, fontsize=11, color=TXT, loc="left")
    ax.set_ylabel(unit); ax.grid(axis="x", visible=False); ax.set_ylim(0, max(vals) * 1.22)

# 1. before / after (interleaved A/B, results/v2/ab-v1-vs-final.txt, medians)
fig, axs = plt.subplots(1, 3, figsize=(10, 3.4))
bars(axs[0], ["v1", "final"], [63452, 89156], [ORANGE, BLUE], lambda v: f"{v/1000:.1f}k", "Write throughput (1M writes)", "ops/s")
bars(axs[1], ["v1", "final"], [4.752, 3.269], [ORANGE, BLUE], lambda v: f"{v:.2f} ms", "p50 latency, loaded", "ms")
bars(axs[2], ["v1", "final"], [0.578, 0.403], [ORANGE, BLUE], lambda v: f"{v*1000:.0f} µs", "p50 latency, low load", "ms")
fig.suptitle("Same machine, runs interleaved v1/final/v1/final: +40% throughput, −31% latency", x=0.01, ha="left", fontsize=12)
fig.tight_layout(); fig.savefig("docs/before-after.png"); plt.close(fig)

# 2. latency vs throughput (results/v2/exp-latency-throughput-curve.txt)
inflight = [8, 16, 32, 64, 128, 256, 512, 1024]
thr = [10207, 15599, 23569, 38345, 52218, 68973, 94835, 89967]
p50 = [0.659, 0.826, 1.020, 1.167, 1.586, 2.231, 3.272, 7.134]
p99 = [2.757, 4.477, 6.915, 9.384, 15.955, 23.604, 34.978, 67.565]
fig, ax = plt.subplots(figsize=(7.5, 4))
ax.plot([t/1000 for t in thr], p50, color=BLUE, lw=2, marker="o", ms=6)
ax.plot([t/1000 for t in thr], p99, color=ORANGE, lw=2, marker="o", ms=6)
ax.set_yscale("log"); ax.set_xlabel("throughput (k writes/s)"); ax.set_ylabel("latency (ms, log scale)")
ax.text(thr[-1]/1000 + 1.5, p50[-1], "p50", color=TXT, va="center"); ax.text(thr[-1]/1000 + 1.5, p99[-1], "p99", color=TXT, va="center")
for i, off in ((0, (-10, 8)), (4, (-20, 8)), (6, (-28, -16)), (7, (-78, 2))):
    ax.annotate(f"{inflight[i]} in flight", (thr[i]/1000, p99[i]), textcoords="offset points", xytext=off, fontsize=8, color=TXT2)
fig.suptitle("3 replicas over TCP: saturates at ~95k writes/s; past 512 in flight only latency grows",
             x=0.01, ha="left", fontsize=11)
ax.set_xlim(0, 108); ax.set_ylim(0.4, 120)
fig.tight_layout(); fig.savefig("docs/latency-throughput.png"); plt.close(fig)

# 3. crash failover vs planned transfer (results/v2/final-suite.txt)
fig, ax = plt.subplots(figsize=(7.5, 2.6))
names = ["planned leader transfer\n(TimeoutNow), median of 10", "leader SIGKILL\n(election), median of 5"]
vals = [11.4, 340.1]
b = ax.barh(names, vals, color=[BLUE, ORANGE], height=0.5, edgecolor="white", linewidth=2)
for r, v in zip(b, vals): ax.text(v + 4, r.get_y() + r.get_height()/2, f"{v:.0f} ms", va="center", color=TXT)
ax.set_xlabel("write unavailability (ms)"); ax.grid(axis="y", visible=False); ax.set_xlim(0, 400)
fig.suptitle("Planned handoff is ~30x shorter than crash failover; 0 of 1.1M acknowledged writes lost",
             x=0.01, ha="left", fontsize=11)
fig.tight_layout(); fig.savefig("docs/failover-vs-transfer.png"); plt.close(fig)

# 4. PreVote / CheckQuorum under a flapping follower (results/v2/exp-prevote-checkquorum-flap.txt, seed 1)
fig, axs = plt.subplots(1, 2, figsize=(10, 3.4))
cfgs = ["neither", "CheckQuorum\nonly", "PreVote\nonly", "both"]
cols = [ORANGE, ORANGE, BLUE, BLUE]
bars(axs[0], cfgs, [11, 11, 1, 1], cols, lambda v: f"{v:.0f}", "Leaders during 10 flaps", "distinct leaders")
bars(axs[1], cfgs, [3.256, 4.327, 0, 0], cols, lambda v: f"{v:.1f} s" if v else "none", "Write outage (gaps > 100 ms) in 20 s", "seconds")
fig.suptitle("One follower cut off 1 s / back 1 s, 10 times: without PreVote every reconnect deposes the leader",
             x=0.01, ha="left", fontsize=12)
fig.tight_layout(); fig.savefig("docs/prevote-flap.png"); plt.close(fig)
print("ok")
