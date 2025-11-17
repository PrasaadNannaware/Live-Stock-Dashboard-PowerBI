# Live Stock Market Dashboard
<img width="1620" height="763" alt="Screenshot 2025-11-17 140709" src="https://github.com/user-attachments/assets/0f2af439-9695-4cb3-97e5-6ee0db77fdc6" />


https://github.com/user-attachments/assets/d284a620-e55f-46d0-a6a5-257194227d9c



## Technologies Used
* Python
* Upstox API
* Power BI Eventstreams
* KQL Database
* data analtiycs
* eventstream
* real-time

This project is an end-to-end data pipeline that captures live stock market data from the Upstox API and visualizes it in a real-time Power BI dashboard.

It demonstrates a modern, event-driven data architecture:

Python is used as the data producer, connecting to the Upstox WebSocket to get live data.

Microsoft Fabric (Power BI Eventstreams) is used as the data ingestion service.

A KQL Database stores the streaming data.

A Power BI Real-Time Dashboard acts as the final consumer, visualizing the live data as it arrives.

✨ Key Features
Real-Time Data: The dashboard updates live, displaying stock prices within seconds of the market tick.

Scalable Ingestion: Uses Power BI Eventstreams, which is built on Azure Event Hubs, to handle high-velocity data.

Live Queries: The dashboard uses KQL (Kusto Query Language) to query the database directly, ensuring visualizations are always in sync.

Complete End-to-End Pipeline: Covers every step of the process, from data collection in Python to final visualization in a dashboard.

🏛️ Technical Architecture & Data Flow
Here is the step-by-step flow of how data moves from the stock market to your screen:

1. Data Collection (Python Script)

A Python script (Stock_market_Live_project.py) authenticates with the Upstox API using an API key and access token.

It subscribes to the Upstox WebSocket feed for specific instruments (e.g., 'Nifty 50' and other stocks).

An on_message handler in the script receives a JSON payload for every live stock tick.

2. Data Ingestion (Power BI Eventstream)

The Python script reformats the received JSON into a simpler structure: { "stock_name": "...", "price": "...", "timestamp": "..." }.

It then sends this JSON payload to a Power BI Eventstream, which acts as the streaming data "front door."

3. Data Storage (KQL Database)

The Eventstream is configured with a KQL Database as its destination.

As data flows into the stream, it is automatically routed and ingested into a table (e.g., Stocks_Live).

During setup, the data schema (data types for stock_name, price, timestamp) was defined to ensure data is stored correctly (e.g., price as a real number).

4. Data Visualization (Real-Time Dashboard)

A Power BI Real-Time Dashboard is built on top of the KQL Database.

This dashboard does not use a traditional Power BI dataset. Instead, each chart tile queries the KQL database directly.

5. Live Queries (KQL)

Each chart on the dashboard is powered by a KQL query. For example:

Line Chart: _Base | where stock_name has 'NSE_INDEX(Nifty 50' | order by timestamp asc | render timechart ...

KPI (Total Records): _Base | summarize count()

Table: _Base | summarize max(price), min(price), avg(price) by stock_name

The final result is a live, interactive dashboard that shows market activity as long as the Python script is running.

💻 Technologies Used
Data Source: Python 3.x, Upstox Python SDK (v2)

Data Ingestion: Power BI Eventstream (Microsoft Fabric)

Data Storage: KQL Database (Microsoft Fabric)

Data Visualization: Power BI Real-Time Dashboard

Query Language: KQL (Kusto Query Language)

Core Python Libraries: upstox-python-sdk, azure-eventhub

Development Tools: VS Code, Git & GitHub
