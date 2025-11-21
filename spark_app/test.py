from pyspark.sql import SparkSession
from pyspark.ml import PipelineModel
from pyspark.sql.types import StructType, StructField, StringType, DoubleType
import random
import json

# Initialize Spark Session
spark = SparkSession.builder \
    .appName("ModelTestRandomData") \
    .master("local[*]") \
    .config("spark.driver.memory", "4g") \
    .getOrCreate()

print("=" * 80)
print("MODEL TESTING WITH RANDOM DATA GENERATION")
print("=" * 80)

# Define the schema based on the original dataset columns
# These are the columns needed BEFORE preprocessing
MARKETS = ["Africa", "Europe", "LATAM", "Pacific Asia", "USCA"]
ORDER_REGIONS = ["Central America", "Caribbean", "South America", "Central Asia", 
                 "Southeast Asia", "East Asia", "Western Europe", "Northern Europe",
                 "Southern Europe", "Eastern Europe", "Sub-Saharan Africa", "North Africa",
                 "Western US", "Eastern US", "Central US", "Southern US", "Canada"]
ORDER_COUNTRIES = ["Mexico", "Costa Rica", "El Salvador", "Guatemala", "Honduras",
                   "Panama", "Dominican Republic", "Haiti", "Puerto Rico",
                   "Colombia", "Venezuela", "Brazil", "Argentina", "Chile", "Peru",
                   "Kazakhstan", "Uzbekistan", "Vietnam", "Thailand", "Indonesia",
                   "Philippines", "China", "Japan", "South Korea", "India",
                   "Germany", "France", "United Kingdom", "Italy", "Spain",
                   "Poland", "Netherlands", "Belgium", "Czech Republic", "Romania",
                   "Nigeria", "South Africa", "Kenya", "Egypt", "Ghana",
                   "United States", "Canada"]
SHIPPING_MODES = ["Standard Class", "Second Class", "First Class", "Same Day"]

def generate_random_data(num_samples=50):
    """Generate random data samples matching the model's input requirements"""
    
    data = []
    for i in range(num_samples):
        sample = {
            "Market": random.choice(MARKETS),
            "Order Region": random.choice(ORDER_REGIONS),
            "Order Country": random.choice(ORDER_COUNTRIES),
            "Shipping Mode": random.choice(SHIPPING_MODES),
            "Days for shipment (scheduled)": float(random.randint(2, 7)),
            "Latitude": round(random.uniform(-60.0, 70.0), 6),
            "Longitude": round(random.uniform(-180.0, 180.0), 6)
        }
        data.append(sample)
    
    return data

def load_and_predict(model_name, num_samples=50):
    """Load a model and make predictions on random data"""
    
    model_path = f"/home/jovyan/work/models/{model_name}"
    
    print(f"\n{'=' * 80}")
    print(f"Testing Model: {model_name.upper()}")
    print(f"{'=' * 80}")
    
    try:
        # Load the complete pipeline model
        print(f"\n[1/4] Loading model from: {model_path}")
        pipeline_model = PipelineModel.load(model_path)
        print("✓ Model loaded successfully!")
        
        # Generate random test data
        print(f"\n[2/4] Generating {num_samples} random samples...")
        random_data = generate_random_data(num_samples)
        
        # Create DataFrame with the correct schema
        schema = StructType([
            StructField("Market", StringType(), True),
            StructField("Order Region", StringType(), True),
            StructField("Order Country", StringType(), True),
            StructField("Shipping Mode", StringType(), True),
            StructField("Days for shipment (scheduled)", DoubleType(), True),
            StructField("Latitude", DoubleType(), True),
            StructField("Longitude", DoubleType(), True)
        ])
        
        test_df = spark.createDataFrame(random_data, schema)
        print(f"✓ Generated {test_df.count()} test samples")
        
        print("\nSample of generated data:")
        test_df.show(5, truncate=False)
        
        # Make predictions using the complete pipeline
        print(f"\n[3/4] Making predictions...")
        predictions = pipeline_model.transform(test_df)
        print("✓ Predictions completed!")
        
        # Show predictions
        print(f"\n[4/4] Prediction Results:")
        predictions.select(
            "Market", 
            "Order Region",
            "Shipping Mode",
            "Days for shipment (scheduled)",
            "prediction",
            "probability"
        ).show(10, truncate=False)
        
        # Calculate prediction statistics
        print("\n" + "=" * 80)
        print("PREDICTION STATISTICS")
        print("=" * 80)
        
        total_count = predictions.count()
        late_count = predictions.filter(predictions.prediction == 1.0).count()
        on_time_count = predictions.filter(predictions.prediction == 0.0).count()
        
        print(f"\nTotal Predictions: {total_count}")
        print(f"Predicted Late Deliveries (1): {late_count} ({late_count/total_count*100:.2f}%)")
        print(f"Predicted On-Time Deliveries (0): {on_time_count} ({on_time_count/total_count*100:.2f}%)")
        
        # Show distribution by shipping mode
        print("\n" + "-" * 80)
        print("Predictions by Shipping Mode:")
        print("-" * 80)
        predictions.groupBy("Shipping Mode", "prediction").count() \
            .orderBy("Shipping Mode", "prediction").show()
        
        # Show distribution by market
        print("\n" + "-" * 80)
        print("Predictions by Market:")
        print("-" * 80)
        predictions.groupBy("Market", "prediction").count() \
            .orderBy("Market", "prediction").show()
        
        return predictions
        
    except Exception as e:
        print(f"\n✗ Error testing model {model_name}: {str(e)}")
        import traceback
        traceback.print_exc()
        return None

if __name__ == "__main__":
    
    # Test available models
    models_to_test = [
        "pipeline_random_forest",
        "pipeline_logistic_regression", 
        "pipeline_gradient_boosting"
    ]
    
    print("\n" + "=" * 80)
    print("AVAILABLE MODELS TO TEST")
    print("=" * 80)
    for model in models_to_test:
        print(f"  • {model}")
    
    # Test each model with 50 random samples
    results = {}
    for model_name in models_to_test:
        predictions = load_and_predict(model_name, num_samples=50)
        if predictions is not None:
            results[model_name] = predictions
    
    print("\n" + "=" * 80)
    print("TESTING COMPLETED")
    print("=" * 80)
    print(f"Successfully tested {len(results)} model(s)")
    
    # Keep Spark session running for inspection
    input("\nPress Enter to exit and stop Spark session...")
    spark.stop()
