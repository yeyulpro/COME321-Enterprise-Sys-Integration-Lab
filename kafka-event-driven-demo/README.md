# 📦 Kafka Inventory & CRM Monitoring System
![Node.js](https://img.shields.io/badge/Node.js-v18+-green)
![KafkaJS](https://img.shields.io/badge/KafkaJS-Event%20Streaming-black)
![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-Distributed-red)
![Confluent Cloud](https://img.shields.io/badge/Confluent-Cloud-blue)
![dotenv](https://img.shields.io/badge/dotenv-Environment-yellow)

This project is a **real-time event-driven simulation** built with **Node.js** and **KafkaJS**. It demonstrates how a **Warehouse Inventory System (Producer)** communicates asynchronously with a **CRM Alert System (Consumer)** using a Kafka topic.

---

## 🚀 Project Overview

This application simulates a dynamic supply chain scenario:

- **Producer (Inventory System):**  
  Generates a random stock update every 5 seconds for hardware products (e.g., laptops, monitors).

- **Consumer (CRM System):**  
  Listens to incoming events and triggers a **high-priority alert** when stock is **3 or less**.

---

## 🧪 Project Nature: Simulation

This is a **functional simulation** of an event-driven architecture in an ERP environment.  
It mimics real-world data flow without requiring a real warehouse or database.

---

## 🏢 Use Cases (Simplified)

### 1. Automated Replenishment
When a product is purchased, the Producer sends a stock update.  
If the Consumer detects low stock, it can automatically trigger a **purchase order** to suppliers.

### 2. Customer Notification (CRM Integration)
If a wishlist item is running low, the system can send real-time alerts like:

> "Only 2 left! Buy now before it's gone!"

### 3. ERP Integration
The Producer and Consumer are **decoupled systems**:
- If the CRM (Consumer) goes offline, Kafka stores the events.
- Once the Consumer is back online, it processes missed events.

---

## 🛠️ Tech Stack & Prerequisites

- **Runtime:** Node.js (v18 or higher)
- **Library:** KafkaJS
- **Cloud Provider:** Confluent Cloud
- **Environment Management:** dotenv

---

## 🏠 Project Structure

```
lab5-kafka/
├── node_modules/
├── src/
│   ├── producer.js     # Inventory System Logic
│   └── consumer.js     # CRM Monitoring Logic
├── .env.example        # Environment variable template
├── .gitignore          # Ignore sensitive files
├── package.json        # Dependencies and scripts
└── README.md           # Project documentation
```

---

## ⚙️ Installation & Setup

### 1. Clone the Repository
```bash
git clone https://github.com/yeyulpro/Event-Driven-Architecture-Kafka.git
cd lab5-kafka
```

### 2. Install Dependencies
```bash
npm install
```

### 3. Environment Configuration

Create a `.env` file in the root directory:

```env
BOOTSTRAP_SERVER=your_broker_address:9092
KEY=your_confluent_api_key
SECRET=your_confluent_api_secret
```

---

## ▶️ How to Run

To run the simulation, open **two terminal windows**.

### Step 1: Start the Consumer (Monitoring System)
```bash
node src/consumer.js
```

### Step 2: Start the Producer (Inventory System)
```bash
node src/producer.js
```

---

## 📊 Data Structure

| Field        | Type    | Description                                   |
|--------------|---------|-----------------------------------------------|
| productId    | String  | Unique product ID (e.g., PROD-123)           |
| productName  | String  | Product name (e.g., Laptop)                  |
| currentStock | Number  | Random value between 0–9                     |
| status       | String  | LOW_STOCK_ALERT or IN_STOCK                  |

---

## ⚠️ Troubleshooting

### 🔹 Connection Error (NaN)
- Ensure `BOOTSTRAP_SERVER` in `.env` does **not include quotes**

### 🔹 Authentication Issues
- Verify your API Key and Secret
- Ensure proper permissions for your Kafka topic (e.g., `crm-events`)

### 🔹 Module Import Errors
- Ensure:
  - File extensions are `.js`
  - `"type": "module"` is set in `package.json`

---

## 📌 Notes

- This project is for **learning and demonstration purposes only**
- It showcases how **event-driven systems** work using Kafka
- No real inventory or CRM system is connected

---

## 👨‍💻 Author

**Yeyul Choi**