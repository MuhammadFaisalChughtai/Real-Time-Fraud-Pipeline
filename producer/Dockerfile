# Use an official Python runtime as a parent image
FROM python:3.9-slim

# Set the working directory in the container
WORKDIR /app

# Copy the requirements file into the container at /app
COPY producer/requirements.txt .

# Install any needed packages specified in requirements.txt
RUN pip install --no-cache-dir -r requirements.txt

# Copy the producer script and the dataset into the container
COPY producer/producer.py .
COPY ../creditcard.csv .

# Run producer.py when the container launches
CMD ["python", "producer.py"]