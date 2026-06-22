import { Kafka } from 'kafkajs';

const kafka = new Kafka({
  clientId: 'e-commerce-app',
  brokers: ['localhost:9092'],
  retry: {
    initialRetryTime: 300,
    retries: 10
  }
});

export const producer = kafka.producer();

export const getConsumer = (groupId) => kafka.consumer({ groupId });

export async function connectProducer() {
  await producer.connect();
  console.log('Kafka Producer connected');
}

export async function createTopics(topics) {
  const admin = kafka.admin();
  try {
    await admin.connect();
    const existingTopics = await admin.listTopics();
    const topicsToCreate = topics.filter(t => !existingTopics.includes(t));
    if (topicsToCreate.length > 0) {
      await admin.createTopics({
        topics: topicsToCreate.map(topic => ({ topic, numPartitions: 1, replicationFactor: 1 })),
      });
      console.log(`Created Kafka topics: ${topicsToCreate.join(', ')}`);
    }
  } catch (error) {
    console.error('Error creating topics:', error);
  } finally {
    await admin.disconnect();
  }
}

export async function runWithRetry(fn, retries = 10, delay = 2000) {
  for (let i = 0; i < retries; i++) {
    try {
      return await fn();
    } catch (err) {
      if (i === retries - 1) throw err;
      console.warn(`[Kafka] Action failed, retrying in ${delay}ms... (${i + 1}/${retries}). Error: ${err.message}`);
      await new Promise(resolve => setTimeout(resolve, delay));
    }
  }
}
