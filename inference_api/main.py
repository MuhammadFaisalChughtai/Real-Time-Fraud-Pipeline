import joblib
import pandas as pd
from fastapi import FastAPI
from pydantic import BaseModel
import os

# Create the FastAPI app
app = FastAPI(title="Fraud Detection API")

# --- Load Model and Scaler at Startup ---
# This is more efficient than loading them for each request.
model_path = os.path.join(os.path.dirname(__file__), 'model.joblib')
scaler_path = os.path.join(os.path.dirname(__file__), 'scaler.joblib')

try:
    model = joblib.load(model_path)
    scaler = joblib.load(scaler_path)
    print("Model and scaler loaded successfully.")
except FileNotFoundError:
    print("Error: model.joblib or scaler.joblib not found. Make sure they are in the 'inference_api' directory.")
    model = None
    scaler = None

# --- Define the Input Data Structure using Pydantic ---
# This ensures that any data sent to the endpoint matches the model's expected features.
class TransactionFeatures(BaseModel):
    V1: float
    V2: float
    V3: float
    V4: float
    V5: float
    V6: float
    V7: float
    V8: float
    V9: float
    V10: float
    V11: float
    V12: float
    V13: float
    V14: float
    V15: float
    V16: float
    V17: float
    V18: float
    V19: float
    V20: float
    V21: float
    V22: float
    V23: float
    V24: float
    V25: float
    V26: float
    V27: float
    V28: float
    scaled_amount: float
    scaled_time: float

# --- Define the Prediction Endpoint ---
@app.post("/predict")
def predict(transaction: TransactionFeatures):
    if not model or not scaler:
        return {"error": "Model or scaler not loaded."}

    # 1. Convert the input data to a Pandas DataFrame
    # The model expects a 2D array, so we create a DataFrame with a single row.
    features_df = pd.DataFrame([transaction.dict()])

    # 2. The scaler was fitted on a DataFrame with specific column order.
    # Ensure the columns in our new DataFrame are in that same order.
    # (This is a robust way to prevent errors if the input JSON order changes)
    required_columns = ['V1', 'V2', 'V3', 'V4', 'V5', 'V6', 'V7', 'V8', 'V9', 'V10',
                        'V11', 'V12', 'V13', 'V14', 'V15', 'V16', 'V17', 'V18', 'V19', 'V20',
                        'V21', 'V22', 'V23', 'V24', 'V25', 'V26', 'V27', 'V28',
                        'scaled_amount', 'scaled_time']
    features_df = features_df[required_columns]

    # 3. Make a prediction
    prediction = model.predict(features_df)
    
    # 4. Get the probability of fraud
    # predict_proba returns probabilities for [class_0, class_1]
    probability = model.predict_proba(features_df)[:, 1]

    # Convert numpy types to native Python types for JSON response
    is_fraud = int(prediction[0])
    fraud_probability = float(probability[0])

    return {"is_fraud": is_fraud, "fraud_probability": fraud_probability}