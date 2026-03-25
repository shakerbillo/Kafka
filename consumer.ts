import 'dotenv/config';
import { Kafka, type Consumer } from 'kafkajs';

const runKafka = async (): Promise<void> => {
	const kafka = new Kafka({
		clientId: process.env.KAFKA_CLIENT_ID ?? 'my-app',
		brokers: [process.env.KAFKA_BROKER ?? 'localhost:9092'],
	});

	const topicName = process.env.KAFKA_TOPIC ?? 'ballers';
	const groupId = process.env.KAFKA_GROUP_ID ?? 'test-group';
	const fromBeginning = process.env.KAFKA_FROM_BEGINNING === 'true';
	const consumer: Consumer = kafka.consumer({ groupId });
	let connected = false;
	let shuttingDown = false;

	const shutdown = async (signal: string): Promise<void> => {
		if (shuttingDown) {
			return;
		}
		shuttingDown = true;
		console.log(`Received ${signal}. Stopping consumer...`);
		try {
			await consumer.stop();
			if (connected) {
				await consumer.disconnect();
			}
			console.log('Consumer stopped cleanly');
		} catch (error: unknown) {
			console.error('Error shutting down consumer:', error);
			process.exitCode = 1;
		}
	};

	process.once('SIGINT', () => {
		void shutdown('SIGINT');
	});
	process.once('SIGTERM', () => {
		void shutdown('SIGTERM');
	});

	try {
		console.log('Connecting to Kafka...');
		await consumer.connect();
		connected = true;
		console.log('Connected to Kafka');

		await consumer.subscribe({ topic: topicName, fromBeginning });
		await consumer.run({
			eachMessage: async ({ topic, partition, message }) => {
				console.log({
					topic,
					partition,
					offset: message.offset,
					value: message.value?.toString(),
				});
			},
		});

		console.log(
			`Subscribed to topic "${topicName}" in group "${groupId}" (fromBeginning=${fromBeginning})`,
		);
	} catch (error: unknown) {
		console.error('Error running Kafka:', error);
		process.exitCode = 1;
		await shutdown('error');
	}
};

runKafka().catch((error: unknown) => {
	console.error('Unhandled Kafka error:', error);
	process.exitCode = 1;
});
