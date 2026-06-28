import json
from kafka import KafkaConsumer
import redis

# 1. Connect to Redis
redis_client = redis.Redis(host='127.0.0.1', port=6379, decode_responses=True)

# 2. Initialize Kafka Consumer listening to both vital topics
# Change value_serializer to value_deserializer
consumer = KafkaConsumer(
    'driver-telemetry',
    'rider-demand',
    bootstrap_servers=['127.0.0.1:9092'],
    auto_offset_reset='latest', 
    value_deserializer=lambda m: json.loads(m.decode('utf-8')) # <- Fixed here
)

# In-memory window state simulation (Hex_ID -> State Tracking)
# In production Flink/Spark handles this state across clusters
spatial_state = {}

def calculate_surge_multiplier(drivers, riders):
    """Core Business Logic Engine."""
    if riders <= 0:
        return 1.0
    if drivers == 0 and riders > 0:
        return 2.5 # Maximum surge penalty capping if completely stranded
    
    # Simple supply-demand ratio calculation
    ratio = riders / drivers
    
    if ratio <= 1.0:
        return 1.0 # Healthy supply balance
    elif ratio <= 2.0:
        return 1.3
    elif ratio <= 4.0:
        return 1.8
    else:
        return 2.5

print("🧠 Analytical Stream Engine Active... Monitoring Kafka logs for surge spikes.")

# 3. Continuous Event Loop
for message in consumer:
    event = message.value
    h3_index = event.get('h3_index')
    event_type = event.get('event_type')
    
    if not h3_index:
        continue
        
    # Initialize state bucket for this hexagon if not present
    if h3_index not in spatial_state:
        spatial_state[h3_index] = {"drivers": 0, "riders": 0}
        
    # 4. State Management Mutation
    if event_type == 'driver_telemetry':
        status = event.get('status')
        if status == 'AVAILABLE':
            spatial_state[h3_index]['drivers'] += 1
    elif event_type == 'rider_demand':
        spatial_state[h3_index]['riders'] += 1
        
    # 5. Surge Recalculation Trigger
    drivers_count = spatial_state[h3_index]['drivers']
    riders_count = spatial_state[h3_index]['riders']
    
    surge = calculate_surge_multiplier(drivers_count, riders_count)
    
    # 6. Push to Fast-Serving Cache Layer (Redis)
    # Key: H3 hexagon string, Value: Current surge factor float
    redis_client.set(f"surge:{h3_index}", surge, ex=30) # 30 second cache TTL expiration
    
    print(f"📊 Zone {h3_index} | Drivers: {drivers_count} | Riders: {riders_count} -> SURGE: {surge}x (Cached in Redis)")