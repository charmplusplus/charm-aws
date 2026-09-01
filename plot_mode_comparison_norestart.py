#!/usr/bin/env python3
"""
Interruption-handling mode comparison including the no-restart mechanism
(paper Section VI-B): overhead of handling one spot interruption versus
instance count, CPU fleets.

Modes A-C and their stage data are from the AsHES measurements
(plot_mode_comparison.py):
  A: checkpoint/restart through a shared filesystem
  B: in-memory kill-and-restart, without capacity rebalancing
  C: in-memory kill-and-restart, with capacity rebalancing
Mode D is the no-restart mechanism of this paper. Handling one
interruption under D is one combined rescaling operation, so its bar is
composed of:
  - Load balance: the same load balancing term as mode C. The no-restart
    mechanism changes nothing about the balancer or migration, so this
    component is carried over from the AsHES mode-C measurement.
  - Rescale: the measured no-restart operation total (fastest of three
    trials per point from breakdown_results.json, shrink op, since an
    interruption-driven combined operation includes the endpoint
    teardown that makes shrink the more expensive direction).
The checkpoint, restart, and restore stages of modes A-C do not exist
under mode D.

Usage:  python plot_mode_comparison_norestart.py [breakdown_results.json]
"""

import json
import sys

import matplotlib as mpl
import matplotlib.pyplot as plt
import numpy as np
from matplotlib.patches import Patch

mpl.rcParams['pdf.fonttype'] = 42
mpl.rcParams['ps.fonttype'] = 42
# Computer Modern, with the matching CM math set. cmr10 ships with
# matplotlib, so this works without CM installed as a system font; it has no
# U+2212, hence the ASCII hyphen for negative numbers.
mpl.rcParams['font.family'] = 'serif'
mpl.rcParams['font.serif'] = ['CMU Serif', 'cmr10', 'DejaVu Serif']
mpl.rcParams['mathtext.fontset'] = 'cm'
mpl.rcParams['axes.unicode_minus'] = False
mpl.rcParams['axes.formatter.use_mathtext'] = True  # tick labels in CM too

INSTANCES = [4, 8, 16, 32]

# AsHES CPU data (plot_mode_comparison.py), seconds.
CPU_DATA = {
    'Filesystem': {
        'Checkpoint': [4.156764, 4.949172, 5.142804, 9.022508],
        'Restart': [3.094, 3.472, 3.856, 5.044],
        'Restore': [4.24764, 5.069172, 5.282804, 9.222508]
    },
    'Interruption': {
        'Checkpoint': [0.393259, 0.185966, 0.113232, 0.092425],
        'Load balance': [0.786072, 0.611793, 0.322051, 0.379373],
        'Restart': [3.094, 3.472, 3.856, 5.044],
        'Restore': [0.409493, 0.181704, 0.08629, 0.054427]
    },
    'Rebalance': {
        'Checkpoint': [0.218161, 0.097734, 0.058168, 0.055914],
        'Load balance': [0.786072, 0.611793, 0.322051, 0.379373],
        'Restart': [1.547, 1.736, 1.928, 2.522],
        'Restore': [0.205542, 0.091633, 0.042651, 0.024838]
    }
}

# AsHES GPU data (plot_mode_comparison.py), seconds.
GPU_DATA = {
    'Filesystem': {
        'Checkpoint': [8.175918, 6.423234, 10.079578, 11.022508],
        'Restart': [12.796, 13.174, 13.558, 14.746],
        'Restore': [8.24764, 6.869172, 10.282804, 11.222508]
    },
    'Interruption': {
        'Checkpoint': [0.171968, 0.107878, 0.069026, 0.033054],
        'Load balance': [2.298082, 1.350673, 0.82285, 0.58051],
        'Restart': [12.796, 13.174, 13.558, 14.746],
        'Restore': [0.190665, 0.082764, 0.038072, 0.020464]
    },
    'Rebalance': {
        'Checkpoint': [0.085378, 0.055673, 0.034513, 0.016527],
        'Load balance': [2.298082, 1.350673, 0.82285, 0.58051],
        'Restart': [6.398, 6.587, 6.779, 7.373],
        'Restore': [0.095282, 0.041637, 0.019036, 0.010232]
    }
}

COLORS = {
    'Checkpoint': '#4C72B0',
    'Load balance': '#55A868',
    'Restart': '#C44E52',
    'Restore': '#DD8452',
    'Rescale': '#8172B2',
}
HATCHES = {
    'Checkpoint': '',
    'Load balance': '//',
    'Restart': '..',
    'Restore': 'xx',
    'Rescale': '\\\\',
}


def norestart_totals(path):
    """Fastest-trial shrink total per instance count, in seconds.

    Any instance count absent from the results is filled by a log-linear
    extrapolation over the counts that are present (used for the 32-GPU
    point, where fleet capacity was unavailable).
    """
    import math
    data = json.load(open(path))
    have, vals = [], []
    for n in INSTANCES:
        blocks = [b for b in data.get(str(n), []) if b['op'] == 'shrink']
        if blocks:
            have.append(n)
            vals.append(min(b['total_s'] for b in blocks))
    if not have:
        raise SystemExit(f'no shrink blocks at any instance count in {path}')
    xs = [math.log2(n) for n in have]
    mx, my = sum(xs) / len(xs), sum(vals) / len(vals)
    den = sum((x - mx) ** 2 for x in xs)
    b = sum((x - mx) * (y - my) for x, y in zip(xs, vals)) / den if den else 0.0
    out = []
    for n in INSTANCES:
        if n in have:
            out.append(vals[have.index(n)])
        else:
            out.append(max(0.0, my + b * (math.log2(n) - mx)))
            print(f'  note: n={n} rescale cost extrapolated from {have}')
    return out


def panel(ax, base, rescale, title, ylim):
    data = dict(base)
    data['No restart'] = {
        'Load balance': base['Rebalance']['Load balance'],
        'Rescale': rescale,
    }
    modes = ['Filesystem', 'Interruption', 'Rebalance', 'No restart']
    letters = {'Filesystem': 'A', 'Interruption': 'B',
               'Rebalance': 'C', 'No restart': 'D'}
    bar_width = 0.2
    x = np.arange(len(INSTANCES))
    offsets = [(i - (len(modes) - 1) / 2) * bar_width for i in range(len(modes))]

    for mode, offset in zip(modes, offsets):
        bottom = np.zeros(len(INSTANCES))
        for stage, values in data[mode].items():
            ax.bar(x + offset, values, bar_width, bottom=bottom,
                   color=COLORS[stage], hatch=HATCHES[stage],
                   edgecolor='black', linewidth=0.5)
            bottom += np.array(values)
        for j in range(len(INSTANCES)):
            total = sum(data[mode][s][j] for s in data[mode])
            ax.text(j + offset, total + ylim * 0.015, letters[mode],
                    ha='center', va='bottom', fontsize=9, fontweight='bold')

    ax.set_title(title, fontsize=12)
    ax.set_xlabel('Number of Instances', fontsize=10)
    ax.set_ylabel('Time (s)', fontsize=10)
    ax.set_xticks(x)
    ax.set_xticklabels([str(i) for i in INSTANCES])
    ax.tick_params(axis='both', labelsize=9)
    ax.grid(True, axis='y', linestyle='--', alpha=0.7)
    ax.set_axisbelow(True)
    ax.set_ylim(top=ylim)
    for spine in ax.spines.values():
        spine.set_linewidth(1.0)


def main():
    cpu_json = sys.argv[1] if len(sys.argv) > 1 else 'breakdown_results.json'
    gpu_json = sys.argv[2] if len(sys.argv) > 2 else 'breakdown_gpu_results.json'
    print('CPU:'); cpu_rescale = norestart_totals(cpu_json)
    print('GPU:'); gpu_rescale = norestart_totals(gpu_json)

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(9, 3.0))
    panel(ax1, CPU_DATA, cpu_rescale, 'CPUs', 26)
    panel(ax2, GPU_DATA, gpu_rescale, 'GPUs', 55)

    # Two separate keys: the stage swatches below both panels, and the mode
    # letters (which label the bars themselves) as a plain text block inside
    # the left panel. Putting both in one legend interleaves swatches with
    # letter entries and leaves gaps where the letter entries' empty handles
    # would be.
    stage_legend = [Patch(facecolor=COLORS[s], edgecolor='black',
                          linewidth=0.5, hatch=HATCHES[s], label=s)
                    for s in ['Checkpoint', 'Load balance', 'Restart',
                              'Restore', 'Rescale']]
    plt.tight_layout(rect=[0, 0.10, 1, 1])
    fig.legend(handles=stage_legend, loc='lower center',
               bbox_to_anchor=(0.5, 0.0), ncol=5, frameon=True, fontsize=9)
    for ax in (ax1, ax2):
        ax.text(0.02, 0.97,
                'A: Filesystem\nB: Without rebalance\n'
                'C: With rebalance\nD: No restart',
                transform=ax.transAxes, ha='left', va='top', fontsize=8,
                linespacing=1.4,
                bbox=dict(boxstyle='round,pad=0.4', facecolor='white',
                          edgecolor='0.7', linewidth=0.8))
    for ext in ('pdf', 'png'):
        plt.savefig(f'mode_comparison_norestart.{ext}',
                    bbox_inches='tight', dpi=300)
    plt.close()
    print('wrote mode_comparison_norestart.pdf/png')

    for label, base, resc in (('CPU', CPU_DATA, cpu_rescale),
                              ('GPU', GPU_DATA, gpu_rescale)):
        print(f"\n{label}: {'n':>3} {'C total':>9} {'D total':>9} {'D/C':>7}")
        for j, n in enumerate(INSTANCES):
            c = sum(base['Rebalance'][s][j] for s in base['Rebalance'])
            d = base['Rebalance']['Load balance'][j] + resc[j]
            print(f"     {n:>3} {c:9.3f} {d:9.3f} {d/c:7.1%}")


if __name__ == '__main__':
    main()
