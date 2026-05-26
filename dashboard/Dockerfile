FROM python:3.11-slim

WORKDIR /app

RUN pip install --no-cache-dir \
    streamlit>=1.32.0 \
    pymongo>=4.6.0 \
    pandas>=2.0.0 \
    plotly>=5.18.0 \
    numpy>=1.24.0 \
    kafka-python>=2.0.2 

COPY . .

EXPOSE 8501

CMD ["streamlit", "run", "app.py", \
     "--server.port=8501", \
     "--server.address=0.0.0.0", \
     "--server.headless=true"]
