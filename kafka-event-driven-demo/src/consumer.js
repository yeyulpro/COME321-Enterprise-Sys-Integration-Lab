
import dotenv from 'dotenv'
import { Kafka } from 'kafkajs';
dotenv.config() 
// 1. Initialize Kafka client with credentials from your .env file
const kafka = new Kafka({
    clientId: 'crm-inventory-consumer',
    brokers: [process.env.BOOTSTRAP_SERVER],
    ssl: true,
    sasl: {
        mechanism: 'plain',
        username: process.env.KEY,
        password: process.env.SECRET,
    },
});

// 2. Create a consumer and assign it to a group
// All consumers in the same group share the load of processing messages
const consumer = kafka.consumer({ groupId: 'crm-inventory-group' });

const run = async () =>
{
    // Connect to the Confluent Cloud cluster
    await consumer.connect();
    console.log('🕵️ CRM Inventory Monitor Connected (Listening Mode)');

    // Subscribe to the specific topic
    // fromBeginning: false means it will only process new messages sent after the consumer starts
    await consumer.subscribe({ topic: 'crm-events', fromBeginning: false });

    // 3. Start the consumer loop
    await consumer.run({
        eachMessage: async ({ topic, partition, message }) =>
        {
            try {
                // Parse the buffer message into a JSON object
                const event = JSON.parse(message.value.toString());
                const timestamp = new Date(event.timestamp).toLocaleTimeString();

                console.log(`\n[${timestamp}] New Inventory Event Received:`);

                // 4. Business Logic: Check the stock status sent by the Producer
                if (event.status === 'LOW_STOCK_ALERT') {
                    // This simulates a CRM automated action
                    console.log(`🚨 ALERT: ${event.productName} (ID: ${event.productId}) is running low!`);
                    console.log(`📉 Current Stock: ${event.currentStock} units.`);
                    console.log(`📧 CRM ACTION: Triggering automated restock emails and notifying customers.`);
                } else {
                    // Standard log for healthy stock levels
                    console.log(`✅ Status: ${event.productName} stock is stable (${event.currentStock} units)`);
                }
            } catch (err) {
                console.error('Error processing message:', err);
            }
        },
    });
};

run().catch(console.error);

// 5. Graceful shutdown: Disconnect from Kafka when the process is stopped (Ctrl+C)
process.on('SIGINT', async () =>
{
    console.log('\nClosing CRM Consumer...');
    await consumer.disconnect();
    process.exit(0);
});