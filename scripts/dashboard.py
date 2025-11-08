# scripts/dashboard.py
import streamlit as st
import pandas as pd
import plotly.graph_objects as go
from plotly.subplots import make_subplots
from kafka import KafkaConsumer
import json
from datetime import datetime
import time

st.set_page_config(
    page_title="NASDAQ Live Dashboard",
    page_icon="📈",
    layout="wide"
)

# Configuration Kafka
def create_kafka_consumer():
    return KafkaConsumer(
        'nasdaq-stocks',
        bootstrap_servers=['localhost:9092'],
        auto_offset_reset='latest',
        value_deserializer=lambda x: json.loads(x.decode('utf-8'))
    )

# Interface Dashboard
st.title("📈 NASDAQ Real-Time Stock Dashboard")
st.markdown("**Architecture Big Data:** Yahoo Finance → Kafka → Spark → HDFS/MongoDB → Dashboard")

# Métriques en temps réel
col1, col2, col3, col4 = st.columns(4)

# Initialisation des données
if 'stock_data' not in st.session_state:
    st.session_state.stock_data = {}

# Lecture des données Kafka
consumer = create_kafka_consumer()

placeholder = st.empty()

try:
    for message in consumer:
        with placeholder.container():
            data = message.value
            symbol = data['symbol']
            
            # Mise à jour des données
            if symbol not in st.session_state.stock_data:
                st.session_state.stock_data[symbol] = []
            
            st.session_state.stock_data[symbol].append(data)
            
            # Garder seulement les 50 derniers points
            if len(st.session_state.stock_data[symbol]) > 50:
                st.session_state.stock_data[symbol].pop(0)
            
            # Métriques principales
            latest_data = st.session_state.stock_data[symbol][-1]
            price_change = latest_data.get('price_change_pct', 0)
            
            with col1:
                st.metric(
                    label=f"{symbol} Price",
                    value=f"${latest_data['price']:.2f}",
                    delta=f"{price_change:.2f}%"
                )
            
            with col2:
                st.metric("Volume", f"{latest_data['volume']:,}")
            
            with col3:
                st.metric("Daily High", f"${latest_data['high']:.2f}")
            
            with col4:
                st.metric("Daily Low", f"${latest_data['low']:.2f}")
            
            # Graphiques temps réel
            st.subheader(f"📊 {symbol} - Price Evolution")
            
            if len(st.session_state.stock_data[symbol]) > 1:
                df = pd.DataFrame(st.session_state.stock_data[symbol])
                df['timestamp'] = pd.to_datetime(df['timestamp'])
                
                fig = go.Figure()
                fig.add_trace(go.Scatter(
                    x=df['timestamp'], 
                    y=df['price'],
                    mode='lines+markers',
                    name='Price',
                    line=dict(color='#00ff00', width=2)
                ))
                
                fig.update_layout(
                    title=f"{symbol} Real-Time Price",
                    xaxis_title="Time",
                    yaxis_title="Price ($)",
                    template="plotly_dark"
                )
                
                st.plotly_chart(fig, use_container_width=True)
            
            # Tableau des dernières transactions
            st.subheader("📋 Latest Stock Data")
            latest_df = pd.DataFrame([latest_data])
            st.dataframe(latest_df, use_container_width=True)
            
            time.sleep(1)  # Rafraîchissement

except KeyboardInterrupt:
    consumer.close()