import 'dotenv/config';
import { Kafka, type Admin } from 'kafkajs';

const runKafka = async (): Promise<void> => {
	const kafka = new Kafka({
		clientId: process.env.KAFKA_CLIENT_ID ?? 'my-app',
		brokers: [process.env.KAFKA_BROKER ?? 'localhost:9092'],
	});

	const topicName = process.env.KAFKA_TOPIC ?? 'ballers';
	const admin: Admin = kafka.admin();
	let connected = false;

	try {
		console.log('Connecting to Kafka...');
		await admin.connect();
		connected = true;
		console.log('Connected to Kafka');

		const created = await admin.createTopics({
			topics: [
				{
					topic: topicName,
					numPartitions: 3,
					replicationFactor: 1,
				},
			],
		});

		if (created) {
			console.log(`Topic "${topicName}" created successfully`);
		} else {
			console.log(`Topic "${topicName}" already exists`);
		}
	} catch (error: unknown) {
		console.error('Error running Kafka:', error);
		process.exitCode = 1;
	} finally {
		if (connected) {
			await admin.disconnect();
		}
		console.log('Kafka operation completed');
	}
};

runKafka().catch((error: unknown) => {
	console.error('Unhandled Kafka error:', error);
	process.exitCode = 1;
});
