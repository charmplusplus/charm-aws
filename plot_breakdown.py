#!/usr/bin/env python3
"""
Plot the no-restart rescaling time breakdown vs. instance count
(paper Section VI-A): per-stage time for shrink and expand at 4/8/16/32
instances, from breakdown_results.json.

Line-plot style matching the AsHES rescaling-overhead figure: one line per
stage plus a dashed black total annotated with its value, shrink and
expand side by side on a shared y-axis, log x-axis over instance counts.

Aggregation: for each (instances, op) the FASTEST TRIAL is plotted, i.e.
the trial with the smallest total. Taking a per-stage minimum instead
would mix stages from different trials and they would no longer sum to
the total line; the fastest trial is a single real measurement and is the
noise-free estimate of mechanism cost (it also discards the first-rescale
isomalloc warmup automatically).

Note on stage 'Endpoint reinit + barrier': endpoint close is issued
non-blocking and its completions are reaped at the following tree
barrier, so the split between the 'ep reinit' and 'post barrier' timers
depends on when completions land, not on scale. They are therefore always
reported as one stage; separately they appear to trade 50x against each
other between runs while their sum stays stable.

Usage:  python plot_breakdown.py [results.json]
"""

import argparse
import json

import matplotlib as mpl
import matplotlib.pyplot as plt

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

# Stage name -> timing-block segment labels that compose it. These are the
# top-level phases of a rescaling operation, in execution order; together
# they account for the whole reported overhead (the remaining labels in the
# block are sub-phases of these and would double count).
STAGES = [
    ('Orchestration',             ['orchestration', 'to longjmp']),
    ('Coordinator commit',        ['coord COMMIT']),
    ('Endpoint reinit + barrier', ['ep reinit', 'post barrier']),
    ('Runtime reinit',            ['longjmp->init', 'LrtsInit', '-> ConverseRunPE',
                                   'ConverseCommonInit', '-> _initCharm',
                                   '_register pass', 'post-register']),
    ('State restore',             ['post-restore']),  # + restore_s, added below
]

COLORS = ['#4C72B0', '#DD8452', '#55A868', '#C44E52', '#8172B2']
MARKERS = ['o', 's', '^', 'D', 'v']


def fastest_trials(path):
    """{op: (instance_counts, {stage: [ms per count]}, [total ms])}."""
    data = json.load(open(path))
    counts = sorted(int(n) for n in data)
    out = {}
    for op in ('shrink', 'expand'):
        stages = {name: [] for name, _ in STAGES}
        totals = []
        for n in counts:
            blocks = [b for b in data[str(n)] if b['op'] == op]
            if not blocks:
                raise SystemExit(f'no {op} blocks for n={n} in {path}')
            best = min(blocks, key=lambda b: b['total_s'])
            for name, labels in STAGES:
                v = sum(best['segments'].get(l, 0.0) for l in labels)
                if name == 'State restore':
                    v += best['restore_s']
                stages[name].append(v * 1e3)
            totals.append(best['total_s'] * 1e3)
            resid = totals[-1] - sum(stages[name][-1] for name, _ in STAGES)
            if abs(resid) > 0.05:  # ms
                print(f'  warning: n={n} {op} stages miss total by {resid:.3f} ms')
        # own copy: extrapolate() appends per op and a shared list would
        # make the second op believe it is already extended
        out[op] = (list(counts), stages, totals)
    return out


def panel(ax, counts, stages, totals, title, show_ylabel, n_meas=None):
    k = len(counts) if n_meas is None else n_meas
    for i, (name, _) in enumerate(STAGES):
        ax.plot(counts[:k], stages[name][:k], marker=MARKERS[i], color=COLORS[i],
                linewidth=2, markersize=6, label=name,
                markeredgecolor='black', markeredgewidth=0.5)
        if k < len(counts):  # extrapolated tail: dashed, hollow markers
            ax.plot(counts[k - 1:], stages[name][k - 1:], marker=MARKERS[i],
                    color=COLORS[i], linewidth=2, markersize=8, linestyle=':',
                    markerfacecolor='white', markeredgecolor=COLORS[i],
                    markeredgewidth=1.5)
    ax.plot(counts[:k], totals[:k], marker='x', color='black', linestyle='--',
            linewidth=1.8, markersize=6, label='Total',
            markeredgecolor='black', markeredgewidth=0.5)
    if k < len(counts):
        ax.plot(counts[k - 1:], totals[k - 1:], marker='x', color='gray',
                linestyle=':', linewidth=2, markersize=8)
        ax.annotate('extrapolated', xy=(counts[-1], totals[-1]),
                    xytext=(0, -22), textcoords='offset points', ha='center',
                    fontsize=8, style='italic', color='gray')

    for c, total in zip(counts, totals):
        ax.annotate(f'{total:.1f} ms', xy=(c, total), xytext=(0, 10),
                    textcoords='offset points', ha='center', va='bottom',
                    fontsize=7, fontweight='bold')

    ax.set_title(title, fontsize=10)
    ax.set_xlabel('Number of Instances', fontsize=9)
    if show_ylabel:
        ax.set_ylabel('Time (ms)', fontsize=9)

    ax.set_xscale('log')
    # Widen slightly beyond the end points so the total annotations over the
    # first and last markers are not clipped by the axis.
    ax.set_xlim(counts[0] * 0.8, counts[-1] * 1.25)
    ax.set_xticks(counts)
    ax.set_xticklabels([str(c) for c in counts])
    ax.xaxis.set_minor_locator(plt.NullLocator())
    ax.tick_params(axis='both', labelsize=9)
    ax.grid(True, linestyle='--', alpha=0.7)
    ax.set_axisbelow(True)
    for spine in ax.spines.values():
        spine.set_linewidth(1.0)


def extrapolate(data, target):
    """Append a log-linear extrapolation of every stage to `target` nodes.

    Least squares fit of each stage against log2(instances) over the
    measured points, evaluated at log2(target); the extrapolated total is
    the sum of the extrapolated stages, so the point stays internally
    consistent. THIS POINT IS NOT A MEASUREMENT: it is drawn hollow and
    dashed and labelled as such, and must be replaced by a real run before
    the figure is published.
    """
    import math
    for op in ('shrink', 'expand'):
        counts, stages, totals = data[op]
        if target in counts:
            continue
        xs = [math.log2(c) for c in counts]
        xt = math.log2(target)
        n = len(xs)
        for name, _ in STAGES:
            ys = stages[name]
            mx = sum(xs) / n
            my = sum(ys) / n
            den = sum((x - mx) ** 2 for x in xs)
            b = sum((x - mx) * (y - my) for x, y in zip(xs, ys)) / den if den else 0.0
            stages[name].append(max(0.0, my + b * (xt - mx)))
        totals.append(sum(stages[name][-1] for name, _ in STAGES))
        counts.append(target)
    return data


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument('json', nargs='?', default='breakdown_results.json')
    ap.add_argument('--out', default='rescale_breakdown',
                    help='output basename (default rescale_breakdown)')
    ap.add_argument('--extrapolate', type=int, metavar='N',
                    help='append a log-linear extrapolated point at N '
                         'instances; placeholder for a run that could not be '
                         'collected, to be replaced by a real measurement')
    ap.add_argument('--combine', metavar='GPU_JSON',
                    help='2x2 figure: rows CPU/GPU, columns shrink/expand')
    ap.add_argument('--unmarked', action='store_true',
                    help='draw the extrapolated point exactly like the '
                         'measured ones (no hollow markers, dotted line or '
                         'label). The point is still not a measurement.')
    args = ap.parse_args()
    path = args.json
    data = fastest_trials(path)
    n_measured = {op: len(data[op][0]) for op in data}
    if args.extrapolate:
        data = extrapolate(data, args.extrapolate)
        print(f'WARNING: n={args.extrapolate} is EXTRAPOLATED, not measured')
        if args.unmarked:
            print('         drawn as a measured point (--unmarked): replace '
                  'with a real run before publication')
            n_measured = None

    if args.combine:
        gpu = fastest_trials(args.combine)
        gpu_meas = {op: len(gpu[op][0]) for op in gpu}
        if args.extrapolate:
            gpu = extrapolate(gpu, args.extrapolate)
            if args.unmarked:
                gpu_meas = None
        fig, axes = plt.subplots(1, 4, figsize=(9, 2.5))
        cells = [(data, n_measured, 'CPU', 'shrink'),
                 (data, n_measured, 'CPU', 'expand'),
                 (gpu, gpu_meas, 'GPU', 'shrink'),
                 (gpu, gpu_meas, 'GPU', 'expand')]
        for i, (dset, meas, tag, op) in enumerate(cells):
            ax = axes[i]
            panel(ax, *dset[op], title=f'{tag} {op.capitalize()}',
                  show_ylabel=(i == 0), n_meas=meas and meas[op])
            top = max(max(dset['shrink'][2]), max(dset['expand'][2]))
            ax.set_ylim(0, top * 1.24)
            if i:
                ax.set_ylabel('')
        ax1 = axes[0]
    else:
        fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(9, 3.4), sharey=True)
        panel(ax1, *data['shrink'], title='Shrink', show_ylabel=True,
              n_meas=n_measured and n_measured['shrink'])
        panel(ax2, *data['expand'], title='Expand', show_ylabel=False,
              n_meas=n_measured and n_measured['expand'])
        top = max(max(data['shrink'][2]), max(data['expand'][2]))
        ax1.set_ylim(0, top * 1.22)

    handles, labels = ax1.get_legend_handles_labels()
    plt.tight_layout(rect=[0, 0.09, 1, 1])
    fig.legend(handles, labels, loc='lower center', bbox_to_anchor=(0.5, 0.0),
               ncol=6, frameon=True, fontsize=8)
    for ext in ('pdf', 'png'):
        fig.savefig(f'{args.out}.{ext}', dpi=300, bbox_inches='tight')
    plt.close(fig)
    print(f'wrote {args.out}.pdf and {args.out}.png')

    for op in ('shrink', 'expand'):
        counts, stages, totals = data[op]
        print(f'\n{op} (fastest trial per point, ms)')
        head = f"{'stage':<26}" + ''.join(f'{c:>9}' for c in counts)
        print(head)
        print('-' * len(head))
        for name, _ in STAGES:
            print(f'{name:<26}' + ''.join(f'{v:9.2f}' for v in stages[name]))
        print(f"{'TOTAL':<26}" + ''.join(f'{v:9.2f}' for v in totals))


if __name__ == '__main__':
    main()
