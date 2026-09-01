#!/usr/bin/env python3
"""
Plot weak scaling data as a bar chart.
Shows performance comparison across different PE counts and configurations.
"""

import matplotlib
matplotlib.use('Agg')  # Use non-interactive backend for better PDF compatibility
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import matplotlib as mpl

# Font settings to match plot_overhead_stacked.py
mpl.rcParams['pdf.fonttype'] = 42
mpl.rcParams['ps.fonttype'] = 42
mpl.rcParams['font.family'] = 'Arial'
mpl.rcParams['hatch.linewidth'] = 1  # Make hatches more visible in PDFs

# CPU weak scaling data (converted to milliseconds)
cpu_data = {
    'PEs': [4, 16, 64, 256],
    'ODF_1': [544.954, 585.752, 929.819, 1271.441],
    'ODF_4': [540.353, 585.001, 927.883, 1273.272],
    'ODF_16': [515.603, 550.591, 915.912, 1258.282],
    'ODF_64': [232.037, 263.249, 662.495, 981.731]
}

# GPU weak scaling data
gpu_data = {
    'PEs': [1, 4, 16, 64],
    'ODF_1': [11.990, 12.270, 12.630, 13.012],
    'ODF_4': [12.049, 12.050, 12.339, 12.423],
    'ODF_16': [12.268, 12.323, 12.558, 12.759],
    'ODF_64': [12.759, 13.035, 12.980, 13.201]
}

def plot_weak_scaling(data, filename_suffix="", title_suffix="", xlabel="Number of PEs", ylim=None):
    """Plot weak scaling data as grouped bar chart."""
    
    # Convert to DataFrame for easier manipulation
    df = pd.DataFrame(data)
    
    # Set up font and figure style to match plot_overhead_stacked.py
    plt.rcParams['font.family'] = 'Arial'
    plt.rcParams['pdf.fonttype'] = 42
    
    # Set up the figure and axis to match plot_overhead_stacked.py
    fig, ax = plt.subplots(figsize=(6, 4))
    
    # Define color palette matching plot_overhead_stacked.py
    colors = ['#4C72B0', '#55A868', '#C44E52', '#DD8452']
    # Define hatches for better LaTeX compatibility - using simple, sparse patterns
    hatches = ['', '/ /', '. .', 'x x']  # Empty, sparse diagonal, sparse horizontal, sparse plus
    
    # Set the width of bars and positions
    bar_width = 0.2
    x_positions = np.arange(len(df['PEs']))
    
    # Create bars for each configuration
    bars1 = ax.bar(x_positions - 1.5*bar_width, df['ODF_1'], bar_width, 
                   label='ODF = 1', color=colors[0], hatch=hatches[0],
                   edgecolor='black', linewidth=0.8)
    bars2 = ax.bar(x_positions - 0.5*bar_width, df['ODF_4'], bar_width, 
                   label='ODF = 4', color=colors[1], hatch=hatches[1],
                   edgecolor='black', linewidth=0.8)
    bars3 = ax.bar(x_positions + 0.5*bar_width, df['ODF_16'], bar_width, 
                   label='ODF = 16', color=colors[2], hatch=hatches[2],
                   edgecolor='black', linewidth=0.8)
    bars4 = ax.bar(x_positions + 1.5*bar_width, df['ODF_64'], bar_width, 
                   label='ODF = 64', color=colors[3], hatch=hatches[3],
                   edgecolor='black', linewidth=0.8)
    
    # Customize the plot to match plot_overhead_stacked.py
    ax.set_xlabel(xlabel, fontsize=12)
    ax.set_ylabel('Time per iteration (ms)', fontsize=12)
    
    # Set x-axis labels
    ax.set_xticks(x_positions)
    ax.set_xticklabels(df['PEs'])
    
    # Add legend positioned in the top left
    ax.legend(loc='upper left', frameon=True)
    
    # Add grid for better readability to match plot_overhead_stacked.py
    ax.grid(True, linestyle='--', alpha=0.7)
    ax.set_axisbelow(True)  # Put grid behind bars
    
    # Set y-axis limit if specified
    if ylim is not None:
        ax.set_ylim(0, ylim)
    
    # Tighter border to match plot_overhead_stacked.py
    for spine in ax.spines.values():
        spine.set_linewidth(1.0)
    
    # Add value labels on top of bars
    def add_value_labels(bars):
        for bar in bars:
            height = bar.get_height()
            ax.annotate(f'{height:.3f}',
                       xy=(bar.get_x() + bar.get_width() / 2, height),
                       xytext=(0, 3),  # 3 points vertical offset
                       textcoords="offset points",
                       ha='center', va='bottom',
                       fontsize=6, rotation=0)
    
    # Add labels to all bar groups
    # add_value_labels(bars1)
    # add_value_labels(bars2)
    # add_value_labels(bars3)
    # add_value_labels(bars4)
    
    # Adjust layout to match plot_overhead_stacked.py
    plt.tight_layout()
    
    # Save the plot
    plt.savefig(f'weak_scaling_comparison{filename_suffix}.png', dpi=300, bbox_inches='tight')
    plt.savefig(f'weak_scaling_comparison{filename_suffix}.pdf', bbox_inches='tight')
    
    print(f"Weak scaling bar chart{title_suffix} saved as weak_scaling_comparison{filename_suffix}.png/pdf")
    
    # Close the plot to match plot_overhead_stacked.py
    plt.close()
    
    # Print some analysis
    print("\n" + "="*60)
    print("WEAK SCALING ANALYSIS")
    print("="*60)
    
    # Calculate efficiency (ideally should remain constant for perfect weak scaling)
    print("\nTime per iteration by ODF:")
    for config in ['ODF_1', 'ODF_4', 'ODF_16', 'ODF_64']:
        print(f"{config:>6}: {df[config].tolist()}")
    
    # Find best performing configuration for each PE count
    print(f"\nBest performing ODF by PE count:")
    for i, pe_count in enumerate(df['PEs']):
        configs = ['ODF_1', 'ODF_4', 'ODF_16', 'ODF_64']
        times = [df[config].iloc[i] for config in configs]
        best_idx = np.argmin(times)
        best_config = configs[best_idx]
        best_time = times[best_idx]
        print(f"{pe_count:>3} PEs: {best_config} ({best_time:.6f}s)")
    
    # Calculate scaling efficiency relative to smallest run
    print(f"\nScaling efficiency (relative to 4 PEs):")
    for config in ['ODF_1', 'ODF_4', 'ODF_16', 'ODF_64']:
        base_time = df[config].iloc[0]  # 4 PEs baseline
        print(f"\n{config}:")
        for i, pe_count in enumerate(df['PEs']):
            current_time = df[config].iloc[i]
            efficiency = base_time / current_time * 100
            print(f"  {pe_count:>3} PEs: {efficiency:>6.1f}% efficiency")

def plot_scaling_trends(data, filename_suffix="", title_suffix="", xlabel="Number of PEs"):
    """Create a line plot showing scaling trends."""
    
    df = pd.DataFrame(data)
    
    # Set up font and figure style to match plot_overhead_stacked.py
    plt.rcParams['font.family'] = 'Arial'
    plt.rcParams['pdf.fonttype'] = 42
    
    # Use same figure size as plot_overhead_stacked.py
    fig, ax = plt.subplots(figsize=(6, 4))
    
    # Define color palette and markers matching plot_overhead_stacked.py
    colors = ['#4C72B0', '#55A868', '#C44E52', '#DD8452']
    markers = ['o', 's', '^', 'D']  # Circle, square, triangle, diamond
    
    # Plot lines for each configuration
    for i, config in enumerate(['ODF_1', 'ODF_4', 'ODF_16', 'ODF_64']):
        label = config.replace('_', ' = ')
        ax.plot(df['PEs'], df[config], marker=markers[i], color=colors[i],
                linewidth=2, markersize=8, label=label, 
                markeredgecolor='black', markeredgewidth=0.5)
    
    # Configure axis to match plot_overhead_stacked.py
    ax.set_xlabel(xlabel, fontsize=12)
    ax.set_ylabel('Time per iteration (ms)', fontsize=12)
    
    ax.set_xscale('log')
    ax.set_xticks(df['PEs'])
    ax.set_xticklabels([str(x) for x in df['PEs']])
    # Disable minor ticks on log scale
    ax.xaxis.set_minor_locator(plt.NullLocator())
    ax.grid(True, linestyle='--', alpha=0.7)
    ax.set_axisbelow(True)  # Put grid behind lines
    
    # Add legend positioned like plot_overhead_stacked.py
    ax.legend(loc='upper center', bbox_to_anchor=(0.5, -0.15), ncol=2, frameon=True)
    
    # Tighter border to match plot_overhead_stacked.py
    for spine in ax.spines.values():
        spine.set_linewidth(1.0)
    
    # Adjust layout
    plt.tight_layout()
    
    plt.savefig(f'weak_scaling_trends{filename_suffix}.png', dpi=300, bbox_inches='tight')
    plt.savefig(f'weak_scaling_trends{filename_suffix}.pdf', bbox_inches='tight')
    
    print(f"Weak scaling line plot{title_suffix} saved as weak_scaling_trends{filename_suffix}.png/pdf")
    
    # Close the plot to match plot_overhead_stacked.py
    plt.close()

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
    
    print("Creating weak scaling plots...")
    
    # Create both bar chart and line plot for CPU data
    plot_weak_scaling(cpu_data, "", " (CPU)")
    plot_scaling_trends(cpu_data, "", " (CPU)")
    
    # Create both bar chart and line plot for GPU data  
    plot_weak_scaling(gpu_data, "_gpu", " (GPU)", xlabel="Number of GPUs", ylim=19)
    plot_scaling_trends(gpu_data, "_gpu", " (GPU)", xlabel="Number of GPUs")
    
    print(f"\n✅ Plots saved as:")
    print(f"   - weak_scaling_comparison.png/pdf (CPU bar chart)")
    print(f"   - weak_scaling_trends.png/pdf (CPU line plot)")
    print(f"   - weak_scaling_comparison_gpu.png/pdf (GPU bar chart)")
    print(f"   - weak_scaling_trends_gpu.png/pdf (GPU line plot)")