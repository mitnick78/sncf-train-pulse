FROM python:3.13-slim

WORKDIR /app
RUN pip install streamlit pandas sqlalchemy psycopg2-binary plotly scikit-learn pyarrow

COPY app.py .

EXPOSE 8501
CMD ["streamlit", "run", "app.py", "--server.address=0.0.0.0"]