#!/usr/bin/env python3
"""
Plot weak scaling data with and without load balancing.
Shows performance comparison across different PE counts with load balancing enabled/disabled.
"""

import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import matplotlib as mpl

# Font settings to match plot_overhead_stacked.py and plot_weak_scaling.py
mpl.rcParams['pdf.fonttype'] = 42
mpl.rcParams['ps.fonttype'] = 42
mpl.rcParams['font.family'] = 'Arial'

# Load balancing comparison data (divided by 500 to get per iteration time, then converted to ms)
lb_data = {
    'PEs': [4, 8, 16, 32, 64, 128, 256],
    'No_LB': [7.0374/500*1000, 11.253/500*1000, 11.147/500*1000, 12.43/500*1000, 12.88/500*1000, 12.96/500*1000, 13.5/500*1000],
    'LB': [6.2336/500*1000, 8.6315/500*1000, 9.519/500*1000, 9.951/500*1000, 10.98/500*1000, 11.66/500*1000, 12.2/500*1000]
}

jacobi_data = {
    'PEs': [4, 16, 64, 256],
    'No_LB': [0.368693*1000, 0.500741*1000, 1.17371*1000, 1.588529*1000],
    'LB': [0.268908*1000, 0.46818*1000, 0.865106*1000, 1.179201*1000]
}

jacobi_gpu_data = {
    'PEs': [1, 4, 16, 64],
    'No_LB': [12.471/10000*1000, 26.3/10000*1000, 33.56/10000*1000, 40.76/10000*1000],
    'LB': [12.712/10000*1000, 25.321/10000*1000, 30.46/10000*1000, 36.78/10000*1000]
}

jacobi_gpu_lb_data = {
    'PEs': [1, 4, 16, 64],
    'No_LB': [4.031/1000*1000, 6.684/1000*1000, 7.488/1000*1000, 8.288/1000*1000],
    'LB': [4.029/1000*1000, 5.984/1000*1000, 6.49/1000*1000, 6.998/1000*1000]
}


def plot_load_balancing_trends(data, filename_suffix="", title_suffix="", xlabel="Number of PEs"):
    """Create a line plot showing load balancing trends."""
    
    df = pd.DataFrame(data)
    
    # Set up font and figure style to match plot_overhead_stacked.py
    plt.rcParams['font.family'] = 'Arial'
    plt.rcParams['pdf.fonttype'] = 42
    
    # Use same figure size as plot_overhead_stacked.py
    fig, ax = plt.subplots(figsize=(6, 4))
    
    # Define color palette and markers matching plot_overhead_stacked.py
    colors = ['#C44E52', '#55A868']  # Red for No LB, Green for LB
    markers = ['o', 's']  # Circle for No LB, square for LB
    
    # Plot lines for each configuration
    ax.plot(df['PEs'], df['No_LB'], marker=markers[0], color=colors[0],
            linewidth=2, markersize=8, label='No Load Balancing', 
            markeredgecolor='black', markeredgewidth=0.5)
    ax.plot(df['PEs'], df['LB'], marker=markers[1], color=colors[1],
            linewidth=2, markersize=8, label='Load Balancing', 
            markeredgecolor='black', markeredgewidth=0.5)
    
    # Configure axis to match plot_overhead_stacked.py
    ax.set_xlabel(xlabel, fontsize=12)
    ax.set_ylabel('Time per iteration (ms)', fontsize=12)
    
    ax.set_xscale('log')
    ax.set_xticks(df['PEs'])
    ax.set_xticklabels([str(x) for x in df['PEs']])
    # Disable minor ticks on log scale
    ax.xaxis.set_minor_locator(plt.NullLocator())
    
    # Set y-axis minimum to 0
    ax.set_ylim(bottom=0, top=1.2*max(df[['No_LB', 'LB']].max()))
    
    ax.grid(True, linestyle='--', alpha=0.7)
    ax.set_axisbelow(True)  # Put grid behind lines
    
    # Add legend positioned like plot_overhead_stacked.py
    ax.legend(loc='upper left', frameon=True)
    
    # Tighter border to match plot_overhead_stacked.py
    for spine in ax.spines.values():
        spine.set_linewidth(1.0)
    
    # Adjust layout
    plt.tight_layout()
    
    plt.savefig(f'load_balancing_trends{filename_suffix}.png', dpi=300, bbox_inches='tight')
    plt.savefig(f'load_balancing_trends{filename_suffix}.pdf', bbox_inches='tight')
    
    print(f"Load balancing line plot{title_suffix} saved as load_balancing_trends{filename_suffix}.png/pdf")
    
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
    
    print("Creating load balancing comparison plots...")
    
    # Create all three plot types
    #plot_load_balancing_comparison(lb_data)
    plot_load_balancing_trends(lb_data, "_lulesh")
    plot_load_balancing_trends(jacobi_data, "_jacobi")
    plot_load_balancing_trends(jacobi_gpu_data, "_jacobi_gpu", xlabel="Number of GPUs")
    plot_load_balancing_trends(jacobi_gpu_lb_data, "_jacobi_gpu_lb", xlabel="Number of GPUs")
    #plot_speedup_analysis(lb_data)
    