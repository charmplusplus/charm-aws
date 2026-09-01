import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import matplotlib as mpl

# Font settings to match plot_overhead_stacked.py
mpl.rcParams['pdf.fonttype'] = 42
mpl.rcParams['ps.fonttype'] = 42
mpl.rcParams['font.family'] = 'Arial'

# Data for the chart - CPU dataset
cpu_data = {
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

# Data for the chart - GPU dataset
gpu_data = {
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

def create_mode_comparison_plot(data, filename_suffix, y_limit=26):
    """Create a mode comparison plot for given data"""
    
    # Instance counts
    instances = [4, 8, 16, 32]

    # Create figure and axis to match plot_overhead_stacked.py
    fig, ax = plt.subplots(figsize=(6, 4))

    # Bar width and positions
    bar_width = 0.25
    x = np.arange(len(instances))

    # Colors for each stage - matching plot_overhead_stacked.py color palette
    colors = {
        'Checkpoint': '#4C72B0',
        'Load balance': '#55A868',
        'Restart': '#C44E52',
        'Restore': '#DD8452'
    }

    # Define hatches for better accessibility
    hatches = {
        'Checkpoint': '',
        'Load balance': '//',
        'Restart': '..',
        'Restore': 'xx'
    }

    # Define modes and their x-axis offsets
    modes = ['Filesystem', 'Interruption', 'Rebalance']
    offsets = [-bar_width, 0, bar_width]

    # Plot each mode
    for mode, offset in zip(modes, offsets):
        stages = list(data[mode].keys())
        bottom = np.zeros(len(instances))
        
        for stage in stages:
            values = data[mode][stage]
            bars = ax.bar(x + offset, values, bar_width, bottom=bottom, 
                         label=stage, color=colors[stage], hatch=hatches[stage], 
                         edgecolor='black', linewidth=0.5)
            bottom += np.array(values)

    # Set labels and title
    ax.set_xlabel('Number of Instances', fontsize=12)
    ax.set_ylabel('Time (s)', fontsize=12)
    ax.set_xticks(x)
    ax.set_xticklabels([str(i) for i in instances])

    # Create legend elements for stages
    from matplotlib.patches import Patch
    stage_legend_elements = [
        Patch(facecolor=colors['Checkpoint'], edgecolor='black', linewidth=0.5, 
              hatch=hatches['Checkpoint'], label='Checkpoint'),
        Patch(facecolor=colors['Load balance'], edgecolor='black', linewidth=0.5, 
              hatch=hatches['Load balance'], label='Load balance'),
        Patch(facecolor=colors['Restart'], edgecolor='black', linewidth=0.5, 
              hatch=hatches['Restart'], label='Restart'),
        Patch(facecolor=colors['Restore'], edgecolor='black', linewidth=0.5, 
              hatch=hatches['Restore'], label='Restore')
    ]

    # Create legend elements for modes
    mode_legend_elements = [
        plt.Line2D([0], [0], color='none', label='A: Filesystem'),
        plt.Line2D([0], [0], color='none', label='B: Without Rebalance'),
        plt.Line2D([0], [0], color='none', label='C: With Rebalance')
    ]

    # Combine legends
    all_legend_elements = stage_legend_elements + mode_legend_elements

    # Add combined legend
    ax.legend(handles=all_legend_elements, loc='upper left', frameon=True, fontsize=10, ncol=2)

    # Add grid for better readability
    ax.grid(True, linestyle='--', alpha=0.7)
    ax.set_axisbelow(True)

    # Add A, B, C labels on top of each bar
    mode_labels = {'Filesystem': 'A', 'Interruption': 'B', 'Rebalance': 'C'}
    for i, (mode, offset) in enumerate(zip(modes, offsets)):
        stages = list(data[mode].keys())
        for j, instance_count in enumerate(instances):
            total = sum(data[mode][stage][j] for stage in stages)
            # Add the letter label (A, B, or C)
            ax.text(j + offset, total + 0.5, mode_labels[mode], 
                    ha='center', va='bottom', fontsize=10, fontweight='bold')

    # Set y-axis limit
    ax.set_ylim(top=y_limit)

    # Tighter border to match plot_overhead_stacked.py
    for spine in ax.spines.values():
        spine.set_linewidth(1.0)

    plt.tight_layout()
    plt.savefig(f'mode_comparison_stacked{filename_suffix}.pdf', bbox_inches='tight', dpi=300)
    plt.savefig(f'mode_comparison_stacked{filename_suffix}.png', bbox_inches='tight', dpi=300)
    print(f"Mode comparison plot saved as mode_comparison_stacked{filename_suffix}.pdf and mode_comparison_stacked{filename_suffix}.png")
    plt.close()

# Generate both plots
create_mode_comparison_plot(cpu_data, "", y_limit=26)  # CPU plot with original filename
create_mode_comparison_plot(gpu_data, "_gpu", y_limit=55)  # GPU plot with higher y-limit
