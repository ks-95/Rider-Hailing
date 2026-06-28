import time
import random
import json
from datetime import datetime
import h3

# Configuration
TOTAL_DRIVERS = 100
DOWNTOWN_LAT = 40.7128   # Center of simulation (e.g., NYC)
DOWNTOWN_LNG = -74.0060
GEO_RESOLUTION = 8       # H3 Hexagon resolution (approx. 0.7 square km)

def generate_gps_coordinate(base_lat, base_lng, variance=0.02):
    """Generates a random GPS coordinate around a base location."""
    lat = base_lat + random.uniform(-variance, variance)
    lng = base_lng + random.uniform(-variance, variance)
    return lat, lng

def create_driver_ping(driver_id):
    """Simulates a single driver's telemetry packet."""
    lat, lng = generate_gps_coordinate(DOWNTOWN_LAT, DOWNTOWN_LNG)
    h3_index = h3.latlng_to_cell(lat, lng, GEO_RESOLUTION)
    return {
        "event_type": "driver_telemetry",
        "driver_id": f"drv_{driver_id}",
        "timestamp": int(time.time()),
        "lat": round(lat, 5),
        "lng": round(lng, 5),
        "h3_index": h3_index,
        "status": random.choice(["AVAILABLE", "AVAILABLE", "OCCUPIED"]) # Weighted towards available
    }

def create_rider_demand():
    """Simulates a rider opening the app to check fares."""
    lat, lng = generate_gps_coordinate(DOWNTOWN_LAT, DOWNTOWN_LNG, variance=0.01) # Tighter variance for high demand core
    h3_index = h3.latlng_to_cell(lat, lng, GEO_RESOLUTION) 
    return {
        "event_type": "rider_demand",
        "rider_id": f"user_{random.randint(10000, 99999)}",
        "timestamp": int(time.time()),
        "lat": round(lat, 5),
        "lng": round(lng, 5),
        "h3_index": h3_index
    }

def run_simulator():
    print("🚀 Starting GoDrive Real-Time Data Simulation... Press Ctrl+C to stop.")
    
    while True:
        # 1. Simulate a subset of drivers sending pings
        active_drivers_this_second = random.randint(15, 30)
        for _ in range(active_drivers_this_second):
            random_driver_id = random.randint(1, TOTAL_DRIVERS)
            driver_data = create_driver_ping(random_driver_id)
            
            # Print to stdout (Later we will direct this to Kafka)
            print(json.dumps(driver_data))
            
        # 2. Simulate random rider demand app-openings
        rider_requests_this_second = random.randint(5, 15)
        for _ in range(rider_requests_this_second):
            rider_data = create_rider_demand()
            print(json.dumps(rider_data))
            
        # Pause for 1 second to mimic real-world clock ticks
        time.sleep(1)

if __name__ == "__main__":
    run_simulator()