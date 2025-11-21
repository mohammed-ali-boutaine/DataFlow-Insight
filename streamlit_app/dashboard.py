"""
DataFlow Insight Dashboard
Real-time monitoring and analytics dashboard using Streamlit
Connected to MongoDB for aggregated insights
"""

import streamlit as st
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
from pymongo import MongoClient
from datetime import datetime, timedelta
import time

# Page configuration
st.set_page_config(
    page_title="DataFlow Insight Dashboard",
    page_icon="📦",
    layout="wide",
    initial_sidebar_state="expanded"
)

# MongoDB connection
@st.cache_resource
def get_mongo_client():
    """Create MongoDB client connection"""
    MONGO_HOST = "mongodb"
    MONGO_PORT = 27017
    MONGO_DB = "dataflow_insight"
    
    client = MongoClient(f"mongodb://{MONGO_HOST}:{MONGO_PORT}/")
    return client[MONGO_DB]

# Data loading functions
@st.cache_data(ttl=10)  # Cache for 10 seconds
def load_overall_statistics():
    """Load overall statistics from MongoDB"""
    db = get_mongo_client()
    collection = db["overall_statistics"]
    
    # Get latest statistics
    data = list(collection.find().sort("timestamp", -1).limit(50))
    
    if not data:
        return pd.DataFrame()
    
    df = pd.DataFrame(data)
    df['timestamp'] = pd.to_datetime(df['timestamp'])
    return df

@st.cache_data(ttl=10)
def load_market_insights():
    """Load market insights from MongoDB"""
    db = get_mongo_client()
    collection = db["market_insights"]
    
    data = list(collection.find().sort("timestamp", -1).limit(200))
    
    if not data:
        return pd.DataFrame()
    
    df = pd.DataFrame(data)
    df['timestamp'] = pd.to_datetime(df['timestamp'])
    return df

@st.cache_data(ttl=10)
def load_shipping_insights():
    """Load shipping mode insights from MongoDB"""
    db = get_mongo_client()
    collection = db["shipping_insights"]
    
    data = list(collection.find().sort("timestamp", -1).limit(200))
    
    if not data:
        return pd.DataFrame()
    
    df = pd.DataFrame(data)
    df['timestamp'] = pd.to_datetime(df['timestamp'])
    return df

# Dashboard UI
def main():
    """Main dashboard function"""
    
    # Header
    st.title("📦 DataFlow Insight Dashboard")
    st.markdown("### Real-time Delivery Monitoring & Predictive Analytics")
    
    # Sidebar
    with st.sidebar:
        st.header("⚙️ Dashboard Settings")
        
        # Auto-refresh toggle
        auto_refresh = st.checkbox("Auto-refresh", value=True)
        
        if auto_refresh:
            refresh_interval = st.slider("Refresh interval (seconds)", 5, 60, 10)
        
        st.markdown("---")
        
        # Connection status
        st.subheader("📡 Connection Status")
        try:
            db = get_mongo_client()
            db.list_collection_names()
            st.success("✓ MongoDB Connected")
        except Exception as e:
            st.error(f"✗ MongoDB Error: {str(e)}")
        
        st.markdown("---")
        st.markdown("**DataFlow Insight v1.0**")
        st.markdown("Powered by Spark & ML")
    
    # Load data
    overall_stats = load_overall_statistics()
    market_insights = load_market_insights()
    shipping_insights = load_shipping_insights()
    
    # Check if data is available
    if overall_stats.empty:
        st.warning("⚠️ No data available yet. Waiting for streaming data...")
        st.info("Make sure the streaming pipeline is running and sending data.")
        time.sleep(5)
        st.rerun()
        return
    
    # Latest statistics
    latest_stats = overall_stats.iloc[0] if not overall_stats.empty else None
    
    # Key Metrics Row
    st.markdown("### 📊 Real-Time Key Metrics")
    
    col1, col2, col3, col4 = st.columns(4)
    
    with col1:
        total = int(latest_stats['total_orders']) if latest_stats is not None else 0
        st.metric(
            label="Total Orders",
            value=f"{total:,}",
            delta=None
        )
    
    with col2:
        late = int(latest_stats['late_deliveries']) if latest_stats is not None else 0
        st.metric(
            label="Late Deliveries",
            value=f"{late:,}",
            delta=f"{(late/total*100):.1f}%" if total > 0 else "0%",
            delta_color="inverse"
        )
    
    with col3:
        on_time = int(latest_stats['on_time_deliveries']) if latest_stats is not None else 0
        st.metric(
            label="On-Time Deliveries",
            value=f"{on_time:,}",
            delta=f"{(on_time/total*100):.1f}%" if total > 0 else "0%",
            delta_color="normal"
        )
    
    with col4:
        risk = float(latest_stats['avg_risk_score']) if latest_stats is not None else 0
        st.metric(
            label="Avg Risk Score",
            value=f"{risk:.3f}",
            delta=None
        )
    
    st.markdown("---")
    
    # Charts Row 1
    col1, col2 = st.columns(2)
    
    with col1:
        st.markdown("### 📈 Delivery Risk Trend")
        if not overall_stats.empty:
            fig = px.line(
                overall_stats.sort_values('timestamp'),
                x='timestamp',
                y='avg_risk_score',
                title='Average Risk Score Over Time',
                labels={'avg_risk_score': 'Risk Score', 'timestamp': 'Time'}
            )
            fig.update_traces(line_color='#FF6B6B', line_width=3)
            fig.update_layout(height=400)
            st.plotly_chart(fig, use_container_width=True)
        else:
            st.info("Waiting for data...")
    
    with col2:
        st.markdown("### 📦 Delivery Status Distribution")
        if latest_stats is not None:
            fig = go.Figure(data=[go.Pie(
                labels=['On-Time', 'Late'],
                values=[latest_stats['on_time_deliveries'], latest_stats['late_deliveries']],
                hole=0.4,
                marker_colors=['#4ECDC4', '#FF6B6B']
            )])
            fig.update_layout(height=400)
            st.plotly_chart(fig, use_container_width=True)
        else:
            st.info("Waiting for data...")
    
    st.markdown("---")
    
    # Charts Row 2 - Market Analysis
    st.markdown("### 🌍 Market Performance Analysis")
    
    if not market_insights.empty:
        # Aggregate market data
        market_agg = market_insights.groupby(['Market', 'prediction_label']).agg({
            'count': 'sum',
            'avg_risk_score': 'mean'
        }).reset_index()
        
        col1, col2 = st.columns(2)
        
        with col1:
            fig = px.bar(
                market_agg,
                x='Market',
                y='count',
                color='prediction_label',
                title='Orders by Market and Status',
                barmode='group',
                color_discrete_map={'On-Time Delivery': '#4ECDC4', 'Late Delivery': '#FF6B6B'}
            )
            fig.update_layout(height=400)
            st.plotly_chart(fig, use_container_width=True)
        
        with col2:
            market_risk = market_insights.groupby('Market')['avg_risk_score'].mean().reset_index()
            fig = px.bar(
                market_risk,
                x='Market',
                y='avg_risk_score',
                title='Average Risk Score by Market',
                color='avg_risk_score',
                color_continuous_scale='Reds'
            )
            fig.update_layout(height=400)
            st.plotly_chart(fig, use_container_width=True)
    else:
        st.info("Waiting for market data...")
    
    st.markdown("---")
    
    # Charts Row 3 - Shipping Mode Analysis
    st.markdown("### 🚚 Shipping Mode Performance")
    
    if not shipping_insights.empty:
        # Aggregate shipping data
        shipping_agg = shipping_insights.groupby(['Shipping_Mode', 'prediction_label']).agg({
            'count': 'sum',
            'avg_risk_score': 'mean'
        }).reset_index()
        
        col1, col2 = st.columns(2)
        
        with col1:
            fig = px.bar(
                shipping_agg,
                x='Shipping_Mode',
                y='count',
                color='prediction_label',
                title='Orders by Shipping Mode and Status',
                barmode='stack',
                color_discrete_map={'On-Time Delivery': '#4ECDC4', 'Late Delivery': '#FF6B6B'}
            )
            fig.update_layout(height=400)
            st.plotly_chart(fig, use_container_width=True)
        
        with col2:
            shipping_risk = shipping_insights.groupby('Shipping_Mode')['avg_risk_score'].mean().reset_index()
            fig = px.bar(
                shipping_risk.sort_values('avg_risk_score', ascending=True),
                x='avg_risk_score',
                y='Shipping_Mode',
                title='Risk Score by Shipping Mode',
                orientation='h',
                color='avg_risk_score',
                color_continuous_scale='RdYlGn_r'
            )
            fig.update_layout(height=400)
            st.plotly_chart(fig, use_container_width=True)
    else:
        st.info("Waiting for shipping data...")
    
    st.markdown("---")
    
    # Data Tables
    st.markdown("### 📋 Recent Insights")
    
    tab1, tab2, tab3 = st.tabs(["Overall Statistics", "Market Insights", "Shipping Insights"])
    
    with tab1:
        if not overall_stats.empty:
            display_df = overall_stats[['timestamp', 'total_orders', 'late_deliveries', 
                                       'on_time_deliveries', 'avg_risk_score']].head(20)
            st.dataframe(display_df, use_container_width=True)
        else:
            st.info("No data available")
    
    with tab2:
        if not market_insights.empty:
            display_df = market_insights[['timestamp', 'Market', 'prediction_label', 
                                         'count', 'avg_risk_score']].head(20)
            st.dataframe(display_df, use_container_width=True)
        else:
            st.info("No data available")
    
    with tab3:
        if not shipping_insights.empty:
            display_df = shipping_insights[['timestamp', 'Shipping_Mode', 'prediction_label', 
                                           'count', 'avg_risk_score']].head(20)
            st.dataframe(display_df, use_container_width=True)
        else:
            st.info("No data available")
    
    # Auto-refresh
    if auto_refresh:
        time.sleep(refresh_interval)
        st.rerun()


if __name__ == "__main__":
    main()
