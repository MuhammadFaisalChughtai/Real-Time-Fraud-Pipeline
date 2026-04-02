FROM python:3.9-slim

WORKDIR /app

# This single RUN command installs all dependencies in a controlled way,
# preventing any binary conflicts. We pin the versions for reproducibility.
RUN pip install --no-cache-dir --upgrade pip && \
    pip install --no-cache-dir \
    "fastapi==0.104.1" \
    "uvicorn[standard]==0.23.2" \
    "scikit-learn==1.3.0" \
    "joblib==1.3.2" \
    "pandas==2.1.1" \
    "numpy==1.26.4"

# Copy the application files into the container
# This includes main.py, model.joblib, and scaler.joblib
COPY inference_api/. .

# Expose the port the app runs on
EXPOSE 8000

# Run the API with Uvicorn
CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000"]