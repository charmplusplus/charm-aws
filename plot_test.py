import boto3
import matplotlib.pyplot as plt
from datetime import datetime, timedelta
from matplotlib.dates import DateFormatter
import time

# Create EC2 client
ec2 = boto3.client('ec2', region_name='us-east-1')

# Calculate time range (past 7 days)
end_time = datetime.utcnow()  # Use current time
start_time = end_time - timedelta(days=7)

# Lists to store all data
all_timestamps = []
all_prices = []

# Make 7 separate API calls, each covering 24 hours
for day in range(7):
    # Calculate start and end times for this 24-hour period
    day_end = end_time - timedelta(days=day)
    day_start = day_end - timedelta(days=1)
    
    print(f"Fetching spot prices for day {7-day}: {day_start.date()} to {day_end.date()}")
    
    # Get spot price history for this 24-hour period
    response = ec2.describe_spot_price_history(
        InstanceTypes=['c5.xlarge'],
        AvailabilityZone='us-east-1a',
        ProductDescriptions=['Linux/UNIX (Amazon VPC)'],
        StartTime=day_start,
        EndTime=day_end
    )
    
    # Extract data from this period
    for entry in response['SpotPriceHistory']:
        all_timestamps.append(entry['Timestamp'])
        all_prices.append(float(entry['SpotPrice']))
    
    # Avoid hitting API rate limits
    if day < 6:  # Don't sleep after the last request
        time.sleep(0.5)  # Brief pause between API calls

# Sort all data chronologically
all_timestamps, all_prices = zip(*sorted(zip(all_timestamps, all_prices), key=lambda x: x[0]))

# Remove duplicate timestamps (if any overlap between API calls)
unique_data = {}
for timestamp, price in zip(all_timestamps, all_prices):
    unique_data[timestamp] = price

# Convert back to lists
all_timestamps = list(unique_data.keys())
all_prices = list(unique_data.values())

print(f"Total price data points: {len(all_timestamps)}")

# On-demand price for reference
ondemand_price = 0.17  # USD/hour for c5.xlarge in us-east-1

# Plot configuration
fig, ax = plt.subplots(figsize=(5, 4))

# Plot as step function (where price changes occur as immediate jumps)
ax.step(all_timestamps, all_prices, where='post', linestyle='-', linewidth=1.5, label='Spot Price')

# Use a small marker at each price change point
ax.plot(all_timestamps, all_prices, 'o', markersize=2, color='blue', alpha=0.5)

# Add horizontal line for on-demand price comparison
ax.axhline(y=ondemand_price, color='r', linestyle='--', linewidth=1, 
           label=f'On-Demand (${ondemand_price}/hr)')

# Set axis labels
ax.set_ylabel('Price (USD/hour)')
ax.set_xlabel('Date')

# Format x-axis dates
date_format = DateFormatter('%m-%d')
ax.xaxis.set_major_formatter(date_format)
fig.autofmt_xdate()

# Add legend in a non-intrusive location
ax.legend(loc='upper right', frameon=True, fontsize=10)

# Add grid for better readability
ax.grid(True, linestyle=':', alpha=0.6)

# Format y-axis as currency
import matplotlib.ticker as ticker
ax.yaxis.set_major_formatter(ticker.FormatStrFormatter('$%.3f'))

# Set y-axis to start from 0
ax.set_ylim(bottom=0)

# Set tight layout and save
plt.tight_layout()
plt.savefig("spot_price_detailed.pdf", bbox_inches='tight', dpi=300)
plt.savefig("spot_price_detailed.png", bbox_inches='tight', dpi=300)
print("Plot saved as spot_price_detailed.pdf and spot_price_detailed.png")

# Print on-demand price information
print(f"\nOn-Demand Price Information:")
print(f"c5.xlarge on-demand price: ${ondemand_price:.3f}/hour")

# Calculate some additional statistics
if all_prices:
    avg_spot_price = sum(all_prices) / len(all_prices)
    min_spot_price = min(all_prices)
    max_spot_price = max(all_prices)
    
    savings_avg = ((ondemand_price - avg_spot_price) / ondemand_price) * 100
    savings_min = ((ondemand_price - min_spot_price) / ondemand_price) * 100
    
    print(f"Average spot price: ${avg_spot_price:.3f}/hour")
    print(f"Minimum spot price: ${min_spot_price:.3f}/hour")
    print(f"Maximum spot price: ${max_spot_price:.3f}/hour")
    print(f"Average savings vs on-demand: {savings_avg:.1f}%")
    print(f"Maximum savings vs on-demand: {savings_min:.1f}%")