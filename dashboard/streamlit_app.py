import streamlit as st
import pandas as pd
from pymongo import MongoClient
import plotly.graph_objects as go
from plotly.subplots import make_subplots
from datetime import datetime, timedelta
import time

# Configuration de la page
st.set_page_config(
    page_title="NASDAQ Tracker",
    page_icon="📈",
    layout="wide"
)

# Connexion MongoDB
@st.cache_resource
def get_mongo_client():
    try:
        client = MongoClient("mongodb://admin:password123@mongodb:27017/")
        return client
    except Exception as e:
        st.error(f"❌ Erreur connexion MongoDB: {e}")
        return None

client = get_mongo_client()

if client:
    db = client.nasdaq
    collection = db.stocks

    # En-tête
    st.title("📈 NASDAQ Stock Tracking Dashboard")
    st.markdown("**Suivi en temps réel des actions NASDAQ**")
    st.markdown("---")

    # Sidebar - Filtres
    st.sidebar.header("🎛️ Filtres")
    
    try:
        symbols = collection.distinct("symbol")
        if not symbols:
            st.warning("⚠️ Aucune donnée dans MongoDB. Vérifiez que le producer et Spark sont lancés.")
            st.stop()
    except Exception as e:
        st.error(f"❌ Erreur lecture MongoDB: {e}")
        st.stop()

    selected_symbol = st.sidebar.selectbox("📊 Action", symbols)

    time_range = st.sidebar.selectbox(
        "⏰ Période",
        ["Dernières 5 min", "Dernière heure", "Aujourd'hui", "Tout"]
    )

    # Calculer la date de début
    now = datetime.now()
    if time_range == "Dernières 5 min":
        start_time = now - timedelta(minutes=5)
    elif time_range == "Dernière heure":
        start_time = now - timedelta(hours=1)
    elif time_range == "Aujourd'hui":
        start_time = now.replace(hour=0, minute=0, second=0)
    else:
        start_time = datetime(2020, 1, 1)

    # Requête MongoDB
    query = {
        "symbol": selected_symbol,
        "timestamp": {"$gte": start_time}
    }

    try:
        data = list(collection.find(query).sort("timestamp", 1).limit(1000))
    except Exception as e:
        st.error(f"❌ Erreur requête: {e}")
        data = []

    if data:
        df = pd.DataFrame(data)
        
        # Conversion timestamp si string
        if df['timestamp'].dtype == 'object':
            df['timestamp'] = pd.to_datetime(df['timestamp'])
        
        # === MÉTRIQUES PRINCIPALES ===
        col1, col2, col3, col4, col5 = st.columns(5)
        
        latest_price = df['close'].iloc[-1]
        first_open = df['open'].iloc[0]
        price_change = latest_price - first_open
        price_change_pct = (price_change / first_open) * 100
        
        col1.metric(
            "💵 Prix Actuel", 
            f"${latest_price:.2f}",
            f"{price_change:+.2f} ({price_change_pct:+.2f}%)"
        )
        
        col2.metric("📈 Max", f"${df['high'].max():.2f}")
        col3.metric("📉 Min", f"${df['low'].min():.2f}")
        col4.metric("📦 Volume Total", f"{df['volume'].sum():,.0f}")
        col5.metric("🔢 Transactions", len(df))
        
        st.markdown("---")
        
        # === GRAPHIQUE PRINCIPAL - CANDLESTICK ===
        st.subheader(f"📊 {selected_symbol} - Évolution des Prix")
        
        fig = make_subplots(
            rows=2, cols=1,
            shared_xaxes=True,
            vertical_spacing=0.03,
            row_heights=[0.7, 0.3],
            subplot_titles=('Prix', 'Volume')
        )
        
        # Candlestick
        fig.add_trace(
            go.Candlestick(
                x=df['timestamp'],
                open=df['open'],
                high=df['high'],
                low=df['low'],
                close=df['close'],
                name=selected_symbol,
                increasing_line_color='#26a69a',
                decreasing_line_color='#ef5350'
            ),
            row=1, col=1
        )
        
        # Ligne de prix moyen
        fig.add_trace(
            go.Scatter(
                x=df['timestamp'],
                y=df['close'].rolling(window=5).mean(),
                name='MA5',
                line=dict(color='orange', width=1)
            ),
            row=1, col=1
        )
        
        # Volume
        colors = ['red' if df['close'].iloc[i] < df['open'].iloc[i] else 'green' 
                  for i in range(len(df))]
        
        fig.add_trace(
            go.Bar(
                x=df['timestamp'],
                y=df['volume'],
                name='Volume',
                marker_color=colors,
                showlegend=False
            ),
            row=2, col=1
        )
        
        fig.update_layout(
            height=700,
            xaxis_rangeslider_visible=False,
            hovermode='x unified',
            template='plotly_dark'
        )
        
        fig.update_xaxes(title_text="Temps", row=2, col=1)
        fig.update_yaxes(title_text="Prix ($)", row=1, col=1)
        fig.update_yaxes(title_text="Volume", row=2, col=1)
        
        st.plotly_chart(fig, use_container_width=True)
        
        # === STATISTIQUES ===
        col1, col2 = st.columns(2)
        
        with col1:
            st.subheader("📊 Statistiques")
            stats_df = pd.DataFrame({
                'Métrique': ['Prix Moyen', 'Écart-type', 'Volatilité (%)', 'Volume Moyen'],
                'Valeur': [
                    f"${df['close'].mean():.2f}",
                    f"${df['close'].std():.2f}",
                    f"{(df['close'].std() / df['close'].mean() * 100):.2f}%",
                    f"{df['volume'].mean():,.0f}"
                ]
            })
            st.dataframe(stats_df, use_container_width=True, hide_index=True)
        
        with col2:
            st.subheader("🔥 Indicateurs Techniques")
            
            # Calculs simples
            ma_5 = df['close'].rolling(window=5).mean().iloc[-1]
            ma_20 = df['close'].rolling(window=20).mean().iloc[-1] if len(df) >= 20 else None
            
            indicators = {
                'MA5': f"${ma_5:.2f}" if not pd.isna(ma_5) else "N/A",
                'MA20': f"${ma_20:.2f}" if ma_20 and not pd.isna(ma_20) else "N/A",
                'Prix/MA5': f"{((latest_price / ma_5 - 1) * 100):+.2f}%" if not pd.isna(ma_5) else "N/A"
            }
            
            for key, value in indicators.items():
                st.metric(key, value)
        
        # === TABLEAU DES DERNIÈRES TRANSACTIONS ===
        st.subheader("📋 Dernières Transactions")
        
        display_df = df[['timestamp', 'open', 'high', 'low', 'close', 'volume']].tail(15)
        display_df = display_df.sort_values('timestamp', ascending=False)
        display_df['volume'] = display_df['volume'].apply(lambda x: f"{x:,.0f}")
        
        for col in ['open', 'high', 'low', 'close']:
            display_df[col] = display_df[col].apply(lambda x: f"${x:.2f}")
        
        st.dataframe(display_df, use_container_width=True, hide_index=True)
        
    else:
        st.warning(f"⚠️ Aucune donnée disponible pour **{selected_symbol}** sur la période sélectionnée")
        st.info("💡 Vérifiez que le producer et Spark sont lancés et envoient des données vers MongoDB")

    # === SIDEBAR - CONTRÔLES ===
    st.sidebar.markdown("---")
    st.sidebar.subheader("⚙️ Contrôles")
    
    if st.sidebar.button("🔄 Rafraîchir"):
        st.rerun()
    
    auto_refresh = st.sidebar.checkbox("🔁 Auto-refresh (30s)")
    
    st.sidebar.markdown("---")
    st.sidebar.info("""
    **📚 Informations**
    - Données : MongoDB
    - Mise à jour : Temps réel
    - Source : Yahoo Finance
    """)
    
    # Auto-refresh
    if auto_refresh:
        time.sleep(30)
        st.rerun()

else:
    st.error("❌ Impossible de se connecter à MongoDB")
    st.info("Vérifiez que le conteneur MongoDB est démarré : `docker ps`")