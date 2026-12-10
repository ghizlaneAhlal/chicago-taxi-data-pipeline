FROM python:3.11-slim
WORKDIR /app
RUN pip install --no-cache-dir 'streamlit==1.41.1' 'boto3==1.36.3' 'pandas==2.2.3' 'pyarrow==19.0.0'
COPY dashboard /app/dashboard
EXPOSE 8501
CMD ["streamlit", "run", "dashboard/app.py", "--server.address=0.0.0.0", "--server.port=8501", "--server.headless=true"]
