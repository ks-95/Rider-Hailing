from fastapi import FastAPI, HTTPException
import redis
import h3

app = FastAPI(title="GoDrive Dynamic Pricing Gateway")

# Connect to the same Redis instance where our consumer is writing data
redis_client = redis.Redis(host='127.0.0.1', port=6379, decode_responses=True)

BASE_FARE = 10.00  # Base cost of a ride in dollars

@app.get("/get-fare")
def get_fare(lat: float, lng: float):
    """
    Simulates the endpoint called when a rider opens their app.
    Translates Lat/Lng to an H3 Cell, checks Redis for a surge, and returns the price.
    """
    try:
        # 1. Instantly convert rider's location to H3 Index (matching our resolution 8)
        rider_hex = h3.latlng_to_cell(lat, lng, 8)
        
        # 2. Query Redis (O(1) complexity lookup)
        surge_multiplier = redis_client.get(f"surge:{rider_hex}")
        
        # 3. System Design Safeguard / Fallback mechanism
        if surge_multiplier is None:
            # If the stream processor crashed or data expired, fall back safely to 1.0x
            surge_multiplier = 1.0
            status = "FALLBACK_BASE_RATE"
        else:
            surge_multiplier = float(surge_multiplier)
            status = "LIVE_SURGE_APPLIED"
            
        # 4. Calculate Final Price
        final_fare = round(BASE_FARE * surge_multiplier, 2)
        
        return {
            "status": "success",
            "pricing_strategy": status,
            "h3_index": rider_hex,
            "surge_multiplier": surge_multiplier,
            "final_fare_usd": final_fare
        }
        
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

if __name__ == "__main__":
    import uvicorn
    # Run the API server on port 8000
    uvicorn.run(app, host="127.0.0.1", port=8000)