#!/usr/bin/env python3
"""
Plot overhead components.
Shows breakdown of different overhead types across number of instances.
"""

import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import matplotlib as mpl

# Font settings to match plot_overhead.py
mpl.rcParams['pdf.fonttype'] = 42
mpl.rcParams['ps.fonttype'] = 42
mpl.rcParams['font.family'] = 'Arial'

def plot_lines_on_ax(ax, df, title, colors, markers, show_ylabel, xlabel='Number of Instances', show_xlabel=True):
    """Helper function to plot a single line plot on a given Axes object."""
    instances = df['Instances'].values
    
    component_labels = ['Checkpoint', 'Restore', 'Load_Balance', 'Restart']
    
    for i, label in enumerate(component_labels):
        ax.plot(instances, df[label], marker=markers[i], color=colors[i], 
                linewidth=2, markersize=8, label=label.replace('_', ' '),
                markeredgecolor='black', markeredgewidth=0.5)

    # Plot Total line separately
    total_values = df['Total']
    ax.plot(instances, total_values, marker=markers[4], color='black', 
            linestyle='--', linewidth=2, markersize=8, label='Total',
            markeredgecolor='black', markeredgewidth=0.5)

    # Add annotations for the Total line
    for i, instance in enumerate(instances):
        total_time = total_values.iloc[i]
        ax.annotate(f"{total_time:.1f}s", 
                   xy=(instance, total_time),
                   xytext=(0, 10), textcoords='offset points',
                   ha='center', va='bottom', fontsize=9, fontweight='bold')

    ax.set_title(title, fontsize=14)
    if show_xlabel:
        ax.set_xlabel(xlabel, fontsize=12)
    if show_ylabel:
        ax.set_ylabel('Time (seconds)', fontsize=12)
    
    ax.set_xscale('log')
    ax.set_xticks(instances)
    ax.set_xticklabels([str(x) for x in instances])
    ax.xaxis.set_minor_locator(plt.NullLocator())
    ax.grid(True, linestyle='--', alpha=0.7)
    ax.set_axisbelow(True)
    
    # Tighter border to match weak_scaling style
    for spine in ax.spines.values():
        spine.set_linewidth(1.0)
    
    max_value = df['Total'].max()
    y_padding = max_value * 0.2 # Increase padding to make room for annotations
    ax.set_ylim(0, max_value + y_padding)

def plot_overhead_lines():
    """Plot overhead data as separate line plots in a single figure for CPU and GPU."""
    
    # DataFrames
    data_cpu_shrink = pd.DataFrame({
        'Instances': [4, 8, 16, 32], 'Load_Balance': [0.388036, 0.292117, 0.166372, 0.126256],
        'Checkpoint': [0.175098, 0.088232, 0.055064, 0.036511], 'Restore': [0.203951, 0.090071, 0.043639, 0.029589],
        'Restart': [1.547, 1.736, 1.928, 2.522], 'Total': [2.314085, 2.20642, 2.193075, 2.714356]
    })
    data_cpu_expand = pd.DataFrame({
        'Instances': [4, 8, 16, 32], 'Load_Balance': [0.398036, 0.319676, 0.155679, 0.253117],
        'Checkpoint': [0.218161, 0.097734, 0.058168, 0.055914], 'Restore': [0.205542, 0.091633, 0.042651, 0.024838],
        'Restart': [1.547, 1.736, 1.928, 2.522], 'Total': [2.368739, 2.245043, 2.184498, 2.855869]
    })
    data_gpu_shrink = pd.DataFrame({
        'Instances': [4, 8, 16, 32], 'Load_Balance': [0.912766, 0.59305, 0.40032, 0.27821],
        'Checkpoint': [0.085378, 0.055673, 0.034513, 0.016527], 'Restore': [0.095282, 0.041637, 0.019036, 0.010232],
        'Restart': [6.398, 6.587, 6.779, 7.373], 'Total': [7.491426, 7.27736, 7.232869, 7.677969]
    })
    data_gpu_expand = pd.DataFrame({
        'Instances': [4, 8, 16, 32], 'Load_Balance': [1.385316, 0.757623, 0.42253, 0.3023],
        'Checkpoint': [0.08659, 0.052205, 0.034513, 0.016527], 'Restore': [0.095383, 0.041127, 0.019036, 0.010232],
        'Restart': [6.498, 6.677, 6.829, 7.493], 'Total': [8.065289, 7.527955, 7.305079, 7.822059]
    })
    data_gpu_shrink_70x = pd.DataFrame({
        'Instances': [4, 8, 16, 32], 'Load_Balance': [0.912766, 0.59305, 0.40032, 0.27821],
        'Checkpoint': [5.97646, 3.89711, 2.41591, 1.15689], 'Restore': [6.66974, 2.91459, 1.33252, 0.71624],
        'Restart': [6.398, 6.587, 6.779, 7.373], 'Total': [19.956966, 13.99175, 10.92775, 9.52434]
    })
    data_gpu_expand_70x = pd.DataFrame({
        'Instances': [4, 8, 16, 32], 'Load_Balance': [1.385316, 0.757623, 0.42253, 0.3023],
        'Checkpoint': [6.0613, 3.65435, 2.41591, 1.15689], 'Restore': [6.67681, 2.87889, 1.33252, 0.71624],
        'Restart': [6.498, 6.677, 6.829, 7.493], 'Total': [20.621426, 13.967863, 10.99996, 9.66843]
    })

    datasets = {
        'cpu': (data_cpu_shrink, data_cpu_expand),
        'gpu': (data_gpu_shrink, data_gpu_expand),
        'gpu_70x': (data_gpu_shrink_70x, data_gpu_expand_70x)
    }
    
    colors = ['#4C72B0', '#DD8452', '#55A868', '#C44E52', 'black']
    markers = ['o', 's', '^', 'D', 'x']
    labels = ['Checkpoint', 'Restore', 'Load Balance', 'Restart', 'Total']

    for name, (shrink_data, expand_data) in datasets.items():
        fig, (ax1, ax2) = plt.subplots(2, 1, figsize=(7, 9), sharex=True)

        xlabel = 'Number of GPUs' if 'gpu' in name else 'Number of Instances'

        plot_lines_on_ax(ax1, shrink_data, 'Shrink', colors, markers, show_ylabel=True,
                         xlabel=xlabel, show_xlabel=False)
        plot_lines_on_ax(ax2, expand_data, 'Expand', colors, markers, show_ylabel=True,
                         xlabel=xlabel, show_xlabel=True)

        # Create shared legend
        handles, lgd_labels = ax1.get_legend_handles_labels()
        fig.legend(handles, lgd_labels, loc='lower center', bbox_to_anchor=(0.5, -0.02), ncol=len(labels), frameon=True)

        plt.tight_layout(rect=[0, 0.05, 1, 0.95]) # Adjust layout for legend and title

        # Save the plot
        filename = f'overhead_line_comparison_{name}'
        print(f"Saving {filename} plots...")
        plt.savefig(f'{filename}.png', dpi=300, bbox_inches='tight')
        plt.savefig(f'{filename}.pdf', bbox_inches='tight')
        print(f"Saved {filename}.png/pdf")
        plt.close(fig)

def analyze_overhead_data():
    """Analyze and print overhead statistics."""
    
    data = {
        'Instances': [4, 8, 16, 32],
        'Load_Balance': [0.549562, 0.569832, 0.383906, 0.315662],
        'Checkpoint': [0.175098, 0.086632, 0.053084, 0.072905],
        'Restore': [0.203951, 0.089399, 0.039436, 0.043018],
        'Restart': [1.547, 1.736, 1.928, 2.522],
        'Total': [2.475611, 2.481863, 2.404426, 2.953585]
    }
    
    df = pd.DataFrame(data)
    
    print("\n" + "="*70)
    print("OVERHEAD ANALYSIS")
    print("="*70)
    
    # Component breakdown
    components = ['Load_Balance', 'Checkpoint', 'Restore', 'Restart']
    component_labels = ['Load Balance', 'Checkpoint', 'Restore', 'Restart']
    
    print(f"\nOverhead breakdown by component (seconds):")
    print(f"{'Instances':<10} {'Load Bal':<10} {'Checkpoint':<12} {'Restore':<10} {'Restart':<10} {'Total':<10}")
    print("-" * 70)
    
    for i, instances in enumerate(df['Instances']):
        print(f"{instances:<10} {df['Load_Balance'].iloc[i]:<10.3f} "
              f"{df['Checkpoint'].iloc[i]:<12.3f} {df['Restore'].iloc[i]:<10.3f} "
              f"{df['Restart'].iloc[i]:<10.3f} {df['Total'].iloc[i]:<10.3f}")
    
    # Calculate percentages
    print(f"\nOverhead breakdown by component (percentages):")
    print(f"{'Instances':<10} {'Load Bal':<10} {'Checkpoint':<12} {'Restore':<10} {'Restart':<10}")
    print("-" * 60)
    
    for i, instances in enumerate(df['Instances']):
        total = df['Total'].iloc[i]
        lb_pct = (df['Load_Balance'].iloc[i] / total) * 100
        cp_pct = (df['Checkpoint'].iloc[i] / total) * 100
        rs_pct = (df['Restore'].iloc[i] / total) * 100
        rt_pct = (df['Restart'].iloc[i] / total) * 100
        
        print(f"{instances:<10} {lb_pct:<10.1f} {cp_pct:<12.1f} {rs_pct:<10.1f} {rt_pct:<10.1f}")
    
    # Dominant component analysis
    print(f"\nDominant overhead component by instance count:")
    for i, instances in enumerate(df['Instances']):
        values = [df[comp].iloc[i] for comp in components]
        max_idx = np.argmax(values)
        dominant_component = component_labels[max_idx]
        dominant_value = values[max_idx]
        total = df['Total'].iloc[i]
        percentage = (dominant_value / total) * 100
        
        print(f"{instances:>2} instances: {dominant_component} ({dominant_value:.3f}s, {percentage:.1f}%)")
    
    # Scaling analysis
    print(f"\nScaling analysis (relative to 4 instances):")
    base_total = df['Total'].iloc[0]  # 4 instances baseline
    
    for component, label in zip(components + ['Total'], component_labels + ['Total']):
        print(f"\n{label}:")
        base_value = df[component].iloc[0]
        for i, instances in enumerate(df['Instances']):
            current_value = df[component].iloc[i]
            ratio = current_value / base_value
            print(f"  {instances:>2} instances: {current_value:.3f}s ({ratio:.2f}x baseline)")

if __name__ == "__main__":
    # Install required packages if not available
    try:
        import matplotlib.pyplot as plt
        import pandas as pd
        import numpy as np
    except ImportError as e:
        print(f"Missing required package: {e}")
        print("Please install with: pip install matplotlib pandas numpy")
        exit(1)
    
    print("Creating overhead line plots...")
    
    # Create stacked plots
    plot_overhead_lines()
    
    # Print analysis
    analyze_overhead_data()
    
    print(f"\n✅ Plots saved as:")
    print(f"   - overhead_line_comparison_cpu.png/pdf")
    print(f"   - overhead_line_comparison_gpu.png/pdf")