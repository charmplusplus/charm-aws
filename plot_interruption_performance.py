#!/usr/bin/env python3
"""
Plot interruption performance data as a bar chart.
Shows execution time comparison between no rebalance and rebalance scenarios.
"""

import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import matplotlib as mpl

# Font settings to match plot_mode_comparison.py
mpl.rcParams['pdf.fonttype'] = 42
mpl.rcParams['ps.fonttype'] = 42
mpl.rcParams['font.family'] = 'Arial'
mpl.rcParams['hatch.linewidth'] = 1  # Make hatches more visible in PDFs

# Interruption performance data
data = {
    'Num_interruptions': [0, 1, 2, 4, 8],
    'No_rebalance': [484, 497.727173, 507.23727, 525.92897, 563.59473],
    'Rebalance': [484, 486.348754, 486.52582, 486.68293, 486.87501]
}

# GPU interruption performance data
gpu_data = {
    'Num_interruptions': [0, 1, 2, 4, 8],
    'No_rebalance': [384, 397.743973, 407.24687, 425.99537, 463.60673],
    'Rebalance': [384, 394.67614, 395.61496, 396.39323, 397.15416]
}

def plot_interruption_performance():
    """
    Create a bar plot comparing execution times with and without rebalance.
    """
    # Create figure and axis to match plot_mode_comparison.py
    fig, ax = plt.subplots(figsize=(6, 4))
    
    # Set up data
    x = np.array(data['Num_interruptions'])
    no_rebalance = np.array(data['No_rebalance'])
    rebalance = np.array(data['Rebalance'])
    
    # Bar width and positions
    bar_width = 0.35
    x_pos = np.arange(len(x))
    
    # Colors matching plot_mode_comparison.py palette
    colors = {
        'No_rebalance': '#C44E52',  # Red color from mode comparison
        'Rebalance': '#4C72B0'      # Blue color from mode comparison
    }
    
    # Define hatches for better accessibility
    hatches = {
        'No_rebalance': '///',  # Diagonal lines
        'Rebalance': ''         # No hatch for cleaner look
    }
    
    # Create bars with consistent styling
    bars1 = ax.bar(x_pos - bar_width/2, no_rebalance, bar_width, 
                   label='Without Rebalance', color=colors['No_rebalance'],
                   hatch=hatches['No_rebalance'],
                   edgecolor='black', linewidth=0.5)
    bars2 = ax.bar(x_pos + bar_width/2, rebalance, bar_width, 
                   label='With Rebalance', color=colors['Rebalance'],
                   hatch=hatches['Rebalance'],
                   edgecolor='black', linewidth=0.5)
    
    # Customize the plot
    ax.set_xlabel('Number of Interruptions', fontsize=12)
    ax.set_ylabel('Execution Time (s)', fontsize=12)
    
    # Set x-axis ticks and labels
    ax.set_xticks(x_pos)
    ax.set_xticklabels([str(i) for i in x])
    
    # Add grid for better readability
    ax.grid(True, linestyle='--', alpha=0.7)
    ax.set_axisbelow(True)
    
    # Customize legend
    ax.legend(loc='upper left', frameon=True, fontsize=10)
    
    # Tighter border to match plot_mode_comparison.py
    for spine in ax.spines.values():
        spine.set_linewidth(1.0)
    
    # Set y-axis limit
    ax.set_ylim(top=650)
    
    # Adjust layout to prevent label cutoff
    plt.tight_layout()
    
    # Save the plot
    plt.savefig('interruption_performance.pdf', bbox_inches='tight', dpi=300)
    plt.savefig('interruption_performance.png', bbox_inches='tight', dpi=300)
    print("Saved interruption_performance.pdf and interruption_performance.png")
    
    plt.close()

def plot_gpu_interruption_performance():
    """
    Create a bar plot comparing GPU execution times with and without rebalance.
    """
    # Create figure and axis to match plot_mode_comparison.py
    fig, ax = plt.subplots(figsize=(6, 4))
    
    # Set up data
    x = np.array(gpu_data['Num_interruptions'])
    no_rebalance = np.array(gpu_data['No_rebalance'])
    rebalance = np.array(gpu_data['Rebalance'])
    
    # Bar width and positions
    bar_width = 0.35
    x_pos = np.arange(len(x))
    
    # Colors matching plot_mode_comparison.py palette
    colors = {
        'No_rebalance': '#C44E52',  # Red color from mode comparison
        'Rebalance': '#4C72B0'      # Blue color from mode comparison
    }
    
    # Define hatches for better accessibility
    hatches = {
        'No_rebalance': '///',  # Diagonal lines
        'Rebalance': ''         # No hatch for cleaner look
    }
    
    # Create bars with consistent styling
    bars1 = ax.bar(x_pos - bar_width/2, no_rebalance, bar_width, 
                   label='Without Rebalance', color=colors['No_rebalance'],
                   hatch=hatches['No_rebalance'],
                   edgecolor='black', linewidth=0.5)
    bars2 = ax.bar(x_pos + bar_width/2, rebalance, bar_width, 
                   label='With Rebalance', color=colors['Rebalance'],
                   hatch=hatches['Rebalance'],
                   edgecolor='black', linewidth=0.5)
    
    # Customize the plot
    ax.set_xlabel('Number of Interruptions', fontsize=12)
    ax.set_ylabel('Execution Time (s)', fontsize=12)
    
    # Set x-axis ticks and labels
    ax.set_xticks(x_pos)
    ax.set_xticklabels([str(i) for i in x])
    
    # Add grid for better readability
    ax.grid(True, linestyle='--', alpha=0.7)
    ax.set_axisbelow(True)
    
    # Customize legend
    ax.legend(loc='upper left', frameon=True, fontsize=10)
    
    # Tighter border to match plot_mode_comparison.py
    for spine in ax.spines.values():
        spine.set_linewidth(1.0)
    
    # Set y-axis limit appropriate for GPU data
    ax.set_ylim(top=500)
    
    # Adjust layout to prevent label cutoff
    plt.tight_layout()
    
    # Save the plot
    plt.savefig('interruption_performance_gpu.pdf', bbox_inches='tight', dpi=300)
    plt.savefig('interruption_performance_gpu.png', bbox_inches='tight', dpi=300)
    print("Saved interruption_performance_gpu.pdf and interruption_performance_gpu.png")
    
    plt.close()

def main():
    """
    Generate interruption performance plots.
    """
    print("Generating interruption performance plots...")
    plot_interruption_performance()
    plot_gpu_interruption_performance()
    print("All plots generated successfully!")

if __name__ == "__main__":
    main()