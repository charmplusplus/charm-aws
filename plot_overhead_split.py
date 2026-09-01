import matplotlib.pyplot as plt
import numpy as np
import matplotlib as mpl

# Set style for scientific publications
mpl.rcParams['pdf.fonttype'] = 42
mpl.rcParams['ps.fonttype'] = 42
mpl.rcParams['font.family'] = 'Arial'

# Data
instances = [1, 2, 4, 8]
rescaling_overhead = [39.668846, 40.828715, 43.729088, 53.425178]
capacity_drop_overhead = [20.478154, 41.865285, 61.080912, 74.784822]

# Plotting setup
fig, ax = plt.subplots(figsize=(5, 4))

# Set width of bars
bar_width = 0.35

# Set position of bars on x-axis
x_pos = np.arange(len(instances))

# Create bars
bar1 = ax.bar(x_pos - bar_width/2, rescaling_overhead, bar_width, 
              label='Rescaling Overhead', color='#4C72B0', edgecolor='black', linewidth=0.5, hatch='//')
bar2 = ax.bar(x_pos + bar_width/2, capacity_drop_overhead, bar_width,
              label='Overhead Due to Capacity Drop', color='#DD8452', edgecolor='black', linewidth=0.5, hatch='..')

# Add values above bars
def add_labels(bars):
    for bar in bars:
        height = bar.get_height()
        ax.text(bar.get_x() + bar.get_width()/2, height + 2,
                f'{height:.1f}s', ha='center', va='bottom', fontsize=9)

add_labels(bar1)
add_labels(bar2)

# Labels and formatting
ax.set_xlabel('Number of Instances Interrupted', fontsize=12)
ax.set_ylabel('Overhead (s)', fontsize=12)
ax.set_xticks(x_pos)
ax.set_xticklabels(instances)
ax.tick_params(axis='both', which='major', labelsize=10)
ax.grid(True, axis='y', linestyle='--', alpha=0.7)
ax.set_axisbelow(True)  # Put grid behind bars

# Add legend
ax.legend(loc='upper left', frameon=True)

# Y-axis range with some padding
ax.set_ylim(0, max(max(rescaling_overhead), max(capacity_drop_overhead)) * 1.15)

# Tighter border
for spine in ax.spines.values():
    spine.set_linewidth(1.0)

# Show plot
plt.tight_layout()
plt.savefig('overhead_comparison.pdf', bbox_inches='tight', dpi=300)
#plt.savefig('overhead_comparison.png', bbox_inches='tight', dpi=300)
plt.show()