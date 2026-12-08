# FEMA claims generator + MongoDB policy-corpus seeder. One image, two entrypoints:
#   python generator.py     (Deployment claims-generator)
#   python seed_policies.py (Job seed-policies)
FROM python:3.12-slim
WORKDIR /app
RUN pip install --no-cache-dir confluent-kafka==2.16.1 pymongo==4.20.0
COPY model.py policies.py generator.py seed_policies.py ./
ENV PYTHONUNBUFFERED=1
CMD ["python", "generator.py"]
