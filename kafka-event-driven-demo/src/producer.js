
import dotenv from 'dotenv'
dotenv.config() 

import 'dotenv/config';
import { Kafka } from 'kafkajs';

const kafka = new Kafka({
    clientId: 'inventory-producer',
    brokers: [process.env.BOOTSTRAP_SERVER],
    ssl: true,
    sasl: {
        mechanism: 'plain',
        username: process.env.KEY,
        password: process.env.SECRET,
    },
});

const producer = kafka.producer();

// --- DYNAMIC DATA GENERATOR ---
const products = [
    { id: 'LAPTOP-001', name: 'High-end Gaming Laptop' },
    { id: 'MOUSE-022', name: 'Wireless Ergonomic Mouse' },
    { id: 'MONITOR-055', name: '4K UltraWide Monitor' },
    { id: 'KEYBOARD-088', name: 'Mechanical RGB Keyboard' }
];

const generateRandomEvent = () =>
{
    const product = products[Math.floor(Math.random() * products.length)];
    const stock = Math.floor(Math.random() * 10); // Random stock 0-9

    return {
        productId: product.id,
        productName: product.name,
        currentStock: stock,
        timestamp: new Date().toISOString(),
        status: stock <= 3 ? 'LOW_STOCK_ALERT' : 'IN_STOCK'
    };
};

const run = async () =>
{
    await producer.connect();
    console.log('📦 Inventory System Producer Connected (Streaming Mode)');

    // Send a dynamic event every 5 seconds
    setInterval(async () =>
    {
        try {
            const stockEvent = generateRandomEvent();

            await producer.send({
                topic: 'crm-events',
                messages: [
                    { value: JSON.stringify(stockEvent) },
                ],
            });

            const emoji = stockEvent.status === 'LOW_STOCK_ALERT' ? '⚠️' : '✅';
            console.log(`${emoji} Event Sent: ${stockEvent.productName} (Stock: ${stockEvent.currentStock})`);
        } catch (err) {
            console.error('Error sending message:', err);
        }
    }, 5000);
};

run().catch(console.error);

// Handle graceful shutdown
process.on('SIGINT', async () =>
{
    console.log('\nClosing Producer...');
    await producer.disconnect();
    process.exit(0);
});