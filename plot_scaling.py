import matplotlib.pyplot as plt
import numpy as np
import scienceplots
plt.style.use(['science', 'ieee'])

# Data
processors = [4, 8, 16, 32, 64, 128]

# Grid size 16384 data
times_grid16384 = [0.355, 0.183, 0.0896, 0.0457, 0.0254, 0.0126]

# Grid size 8192 data
times_grid8192 = [0.08584, 0.04358, 0.02226, 0.01202, 0.00606, 0.00354]

# Create figure and axis
fig, ax = plt.subplots(figsize=(5, 4))

# Plot data
ax.plot(processors, times_grid16384, 'o-', color='#4C72B0', linewidth=2, markersize=8, label='$16k \\times 16k$')
ax.plot(processors, times_grid8192, 's-', color='#DD8452', linewidth=2, markersize=8, label='$8k \\times 8k$')

# Set x-axis to log scale
ax.set_xscale('log', base=2)
ax.set_yscale('log', base=10)

# Set x-ticks to specifically show the processor counts
ax.set_xticks(processors)
ax.set_xticklabels(processors)

# Add grid
ax.grid(True, which="both", ls="-", alpha=0.2)

# Labels and title
ax.set_xlabel('Number of Processors', fontsize=12)
ax.set_ylabel('Time per iteration (seconds)', fontsize=12)
#ax.set_title('Strong Scaling Performance', fontsize=14)

# Add legend
ax.legend(loc='upper right', fontsize=12)

# Calculate ideal strong scaling (T_p = T_1/p)
ideal_scaling16384 = [times_grid16384[0] * (4 / p) for p in processors]
ideal_scaling8192 = [times_grid8192[0] * (4 / p) for p in processors]

ax.plot(processors, ideal_scaling16384, 'b--', alpha=0.5, label='Ideal Scaling (16384)')
ax.plot(processors, ideal_scaling8192, 'r--', alpha=0.5, label='Ideal Scaling (8192)')

# Adjust layout
#plt.tight_layout()

# Show plot
plt.savefig("scaling.pdf")