import matplotlib.pyplot as plt
import numpy as np
import matplotlib as mpl

mpl.rcParams['pdf.fonttype'] = 42
mpl.rcParams['ps.fonttype'] = 42
mpl.rcParams['font.family'] = 'Arial'

# Data
instances = ['1', '2', '4', '8']  # Treating as strings now

# Shrink data
shrink_checkpoint = [0.04633, 0.057515, 0.072147, 0.08225]
shrink_load_balance = [14.429129, 14.471666, 14.445735, 14.522445]
shrink_restart = [1.1, 1.111, 1.094, 0.916]
shrink_restore = [0.64259, 0.644, 0.652546, 0.6852]
shrink_total = [16.218049, 16.284181, 16.264428, 16.205895]

# Expand data
expand_checkpoint = [0.059378, 0.058884, 0.067566, 0.085184]
expand_load_balance = [15.482159, 16.57965, 19.488457, 29.199158]
expand_restart = [7.265, 7.262, 7.253, 7.253]
expand_restore = [0.64426, 0.644, 0.655637, 0.681941]
expand_total = [23.450797, 24.544534, 27.46466, 37.219283]

# Data size data
data_size = ['128', '512', '2048']  # Treating as strings now
size_checkpoint = [0.049,	0.054,	0.105708]
size_load_balance = [0.5,	6.02,	29.911288]
size_restart = [8.365,	8.365,	8.365]
size_restore = [1.18,	1.2,	1.28685]
size_total = [10.094,	15.639,	39.668846]

# Define color palette matching plot_overhead_split.py
colors = ['#4C72B0', '#55A868', '#C44E52', '#DD8452']
# Define hatches for better accessibility
hatches = ['', '//', '..', 'xx']  # Empty, diagonal right, diagonal left, cross-hatched

# Function to create and save a stacked bar chart
def create_stacked_bar_chart(instances, checkpoint, load_balance, restart, restore, title, filename):
    # Create new figure
    fig, ax = plt.subplots(figsize=(6, 4))
    
    # Set positions for bars
    x_pos = np.arange(len(instances))
    width = 0.7
    
    # Convert to numpy arrays for easier manipulation
    checkpoint = np.array(checkpoint)
    load_balance = np.array(load_balance)
    restart = np.array(restart)
    restore = np.array(restore)
    
    # Create stacked bars with matching colors and hatches for accessibility
    p1 = ax.bar(x_pos, checkpoint, width, label='Checkpoint', 
                color=colors[0], edgecolor='black', linewidth=0.5, hatch=hatches[0])
    p2 = ax.bar(x_pos, load_balance, width, bottom=checkpoint, label='Load Balance', 
                color=colors[1], edgecolor='black', linewidth=0.5, hatch=hatches[1])
    
    # Calculate cumulative heights for next bars
    bottom2 = checkpoint + load_balance
    p3 = ax.bar(x_pos, restart, width, bottom=bottom2, label='Restart', 
                color=colors[2], edgecolor='black', linewidth=0.5, hatch=hatches[2])
    
    bottom3 = bottom2 + restart
    p4 = ax.bar(x_pos, restore, width, bottom=bottom3, label='Restore', 
                color=colors[3], edgecolor='black', linewidth=0.5, hatch=hatches[3])
    
    # Configure axis
    ax.set_xlabel('Number of Instances Interrupted', fontsize=12)
    ax.set_ylabel('Time (seconds)', fontsize=12)
    ax.set_xticks(x_pos)
    ax.set_xticklabels(instances)
    ax.grid(True, axis='y', linestyle='--', alpha=0.7)
    ax.set_axisbelow(True)  # Put grid behind bars

    # Calculate maximum total height
    max_total = max([checkpoint[i] + load_balance[i] + restart[i] + restore[i] for i in range(len(instances))])
    
    # Set y-axis limits with extra padding
    y_padding = max_total * 0.15  # 15% padding
    ax.set_ylim(0, max_total + y_padding)
    
    # Add total time as text on top of each bar
    for i, pos in enumerate(x_pos):
        total_time = checkpoint[i] + load_balance[i] + restart[i] + restore[i]
        ax.text(pos, total_time + (max_total * 0.03), f"{total_time:.1f}s", 
                ha='center', va='bottom', fontsize=9, fontweight='bold')
    
    # Add legend with better position and style
    ax.legend(loc='upper center', bbox_to_anchor=(0.5, -0.15), ncol=4, frameon=True)
    
    # Tighter border
    for spine in ax.spines.values():
        spine.set_linewidth(1.0)
    
    # Save the figure
    plt.tight_layout()
    plt.savefig(filename, dpi=300, bbox_inches='tight')
    plt.close()

def create_stacked_bar_chart_size(instances, checkpoint, load_balance, restart, restore, title, filename):
    # Create new figure
    fig, ax = plt.subplots(figsize=(6, 4))
    
    # Set positions for bars
    x_pos = np.arange(len(instances))
    width = 0.7
    
    # Convert to numpy arrays for easier manipulation
    checkpoint = np.array(checkpoint)
    load_balance = np.array(load_balance)
    restart = np.array(restart)
    restore = np.array(restore)
    
    # Create stacked bars with matching colors and hatches for accessibility
    p1 = ax.bar(x_pos, checkpoint, width, label='Checkpoint', 
                color=colors[0], edgecolor='black', linewidth=0.5, hatch=hatches[0])
    p2 = ax.bar(x_pos, load_balance, width, bottom=checkpoint, label='Load Balance', 
                color=colors[1], edgecolor='black', linewidth=0.5, hatch=hatches[1])
    
    # Calculate cumulative heights for next bars
    bottom2 = checkpoint + load_balance
    p3 = ax.bar(x_pos, restart, width, bottom=bottom2, label='Restart', 
                color=colors[2], edgecolor='black', linewidth=0.5, hatch=hatches[2])
    
    bottom3 = bottom2 + restart
    p4 = ax.bar(x_pos, restore, width, bottom=bottom3, label='Restore', 
                color=colors[3], edgecolor='black', linewidth=0.5, hatch=hatches[3])
    
    # Configure axis
    ax.set_xlabel('Total data size (MB)', fontsize=12)
    ax.set_ylabel('Time (seconds)', fontsize=12)
    ax.set_xticks(x_pos)
    ax.set_xticklabels(instances)
    ax.grid(True, axis='y', linestyle='--', alpha=0.7)
    ax.set_axisbelow(True)  # Put grid behind bars

    # Calculate maximum total height
    max_total = max([checkpoint[i] + load_balance[i] + restart[i] + restore[i] for i in range(len(instances))])
    
    # Set y-axis limits with extra padding
    y_padding = max_total * 0.15  # 15% padding
    ax.set_ylim(0, max_total + y_padding)
    
    # Add total time as text on top of each bar
    for i, pos in enumerate(x_pos):
        total_time = checkpoint[i] + load_balance[i] + restart[i] + restore[i]
        ax.text(pos, total_time + (max_total * 0.03), f"{total_time:.1f}s", 
                ha='center', va='bottom', fontsize=9, fontweight='bold')
    
    # Add legend with better position and style
    ax.legend(loc='upper center', bbox_to_anchor=(0.5, -0.15), ncol=4, frameon=True)
    
    # Tighter border
    for spine in ax.spines.values():
        spine.set_linewidth(1.0)
    
    # Save the figure
    plt.tight_layout()
    plt.savefig(filename, dpi=300, bbox_inches='tight')
    plt.close()

# Create and save separate plots
create_stacked_bar_chart(
    instances, 
    shrink_checkpoint, 
    shrink_load_balance, 
    shrink_restart, 
    shrink_restore, 
    'Shrink Performance', 
    'shrink_performance.pdf'
)

create_stacked_bar_chart(
    instances, 
    expand_checkpoint, 
    expand_load_balance, 
    expand_restart, 
    expand_restore, 
    'Expand Performance', 
    'expand_performance.pdf'
)

create_stacked_bar_chart_size(
    data_size, 
    size_checkpoint, 
    size_load_balance, 
    size_restart, 
    size_restore, 
    'Data Size Performance', 
    'data_size_performance.pdf'
)


# Optional: Show confirmation message
print("Plots saved as shrink_performance.pdf/png and expand_performance.pdf/png")